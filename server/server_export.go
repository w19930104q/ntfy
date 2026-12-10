package server

import (
	"archive/zip"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"path"
	"regexp"
	"strconv"
	"strings"
	"time"

	"heckel.io/ntfy/v2/log"
	"heckel.io/ntfy/v2/message"
	"heckel.io/ntfy/v2/model"
	"heckel.io/ntfy/v2/util"
)

const (
	tagTopicExport         = "topic_export"
	exportArchiveFormat    = "ntfy-topic-export-v1"
	exportMessagesEntry    = "messages.json"
	exportManifestEntry    = "manifest.json"
	exportReadmeEntry      = "README.txt"
	exportAttachmentsDir   = "attachments"
	exportAttachmentBuffer = 64 * 1024
	exportMaxNameLength    = 180
)

var (
	// topicArchivePathRegex matches the native ntfy topic route. The optional suffix lets
	// direct browser/curl requests name the downloaded archive.
	topicArchivePathRegex = regexp.MustCompile(`^/([-_A-Za-z0-9]{1,64})/(?:export|archive)(?:\.zip)?$`)

	// apiTopicExportPathRegex is a REST-style alias for clients that prefer /v1/topics/...
	apiTopicExportPathRegex = regexp.MustCompile(`^/(?:api/)?(?:v1/)?topics/([-_A-Za-z0-9]{1,64})/(?:export|archive)(?:\.zip)?$`)

	exportFileURLPathRegex = regexp.MustCompile(`^/file/[-_A-Za-z0-9]{1,64}(?:\.[A-Za-z0-9]{1,16})?$`)
	exportControlCharRegex = regexp.MustCompile(`[\x00-\x1f\x7f/\\]+`)
	exportMonthsRegex      = regexp.MustCompile(`^(\d+)\s*(?:months?|mo)$`)
)

type exportTimeRange struct {
	start time.Time
	end   time.Time
}

type exportManifest struct {
	Format                  string    `json:"format"`
	Topic                   string    `json:"topic"`
	GeneratedAt             time.Time `json:"generated_at"`
	StartTime               int64     `json:"start_time"`
	EndTime                 int64     `json:"end_time"`
	StartTimeRFC3339        string    `json:"start_time_rfc3339"`
	EndTimeRFC3339          string    `json:"end_time_rfc3339"`
	MessageCount            int       `json:"message_count"`
	AttachmentCount         int       `json:"attachment_count"`
	AttachmentBytes         int64     `json:"attachment_bytes"`
	ExternalAttachmentCount int       `json:"external_attachment_count"`
	MissingAttachmentCount  int       `json:"missing_attachment_count"`
	Notes                   []string  `json:"notes,omitempty"`
}

// exportMessage is the JSON row written to messages.json. It keeps the complete ntfy message
// shape and adds the archive-relative path for files packaged beside the JSON.
type exportMessage struct {
	*model.Message
	Attachment *exportAttachment `json:"attachment,omitempty"`
}

type exportAttachment struct {
	model.Attachment
	ArchivePath string `json:"archive_path,omitempty"`
}

type exportStats struct {
	messageCount        int
	attachmentCount     int
	attachmentBytes     int64
	externalAttachments int
	missingAttachments  int
}

// handleTopicExport streams a topic's time-ranged messages and local attachments as a ZIP
// archive. The database query is keyset-paginated and every ZIP entry is written as the data
// is read, so a 100k-message export does not accumulate the message slice or attachment bytes.
func (s *Server) handleTopicExport(w http.ResponseWriter, r *http.Request, _ *visitor) error {
	matches := topicArchivePathRegex.FindStringSubmatch(r.URL.Path)
	if len(matches) != 2 {
		return errHTTPNotFound
	}
	topicID := matches[1]
	rng, err := parseExportTimeRange(r, time.Now())
	if err != nil {
		return err
	}

	archiveName := fmt.Sprintf(
		"ntfy-%s-export-%s-%s.zip",
		topicID,
		rng.start.UTC().Format("20060102T150405Z"),
		rng.end.UTC().Format("20060102T150405Z"),
	)
	w.Header().Set("Content-Type", "application/zip")
	w.Header().Set("Content-Disposition", `attachment; filename="`+archiveName+`"`)
	w.Header().Set("Access-Control-Allow-Origin", s.config.AccessControlAllowOrigin)
	w.Header().Set("Cache-Control", "no-store")
	w.Header().Set("X-Content-Type-Options", "nosniff")
	w.WriteHeader(http.StatusOK)

	zw := zip.NewWriter(w)
	stats := &exportStats{}
	attachmentBuffer := make([]byte, exportAttachmentBuffer)
	streamErr := s.writeExportArchive(r.Context(), zw, topicID, rng, stats, attachmentBuffer)
	if streamErr == nil {
		manifest := exportManifest{
			Format:                  exportArchiveFormat,
			Topic:                   topicID,
			GeneratedAt:             time.Now().UTC(),
			StartTime:               rng.start.Unix(),
			EndTime:                 rng.end.Unix(),
			StartTimeRFC3339:        rng.start.UTC().Format(time.RFC3339),
			EndTimeRFC3339:          rng.end.UTC().Format(time.RFC3339),
			MessageCount:            stats.messageCount,
			AttachmentCount:         stats.attachmentCount,
			AttachmentBytes:         stats.attachmentBytes,
			ExternalAttachmentCount: stats.externalAttachments,
			MissingAttachmentCount:  stats.missingAttachments,
			Notes: []string{
				"messages.json contains a chronological JSON array of all published messages in the requested range.",
				"Server-hosted attachments are stored under attachments/<message-id>/<original-filename>.",
				"External attachment URLs are retained in messages.json and were not downloaded by this export.",
			},
		}
		manifestEntry, createErr := zw.Create(exportManifestEntry)
		if createErr == nil {
			streamErr = json.NewEncoder(manifestEntry).Encode(manifest)
		} else {
			streamErr = createErr
		}
	}
	if closeErr := zw.Close(); streamErr == nil && closeErr != nil {
		streamErr = closeErr
	}
	if streamErr != nil {
		// The response status and ZIP stream have already started. Returning an error here would
		// make the central error handler append a JSON error document to the ZIP body. Log the
		// failure and let the client observe the truncated/invalid archive.
		log.Tag(tagTopicExport).Err(streamErr).
			Field("topic", topicID).
			Field("start", rng.start.Unix()).
			Field("end", rng.end.Unix()).
			Field("messages", stats.messageCount).
			Warn("Topic export failed after response started")
	}
	return nil
}

// handleAPITopicExport accepts the REST-style alias, applies the same read authorization and
// request rate limiting, and rewrites the request to the native topic export route.
func (s *Server) handleAPITopicExport(w http.ResponseWriter, r *http.Request, v *visitor) error {
	matches := apiTopicExportPathRegex.FindStringSubmatch(r.URL.Path)
	if len(matches) != 2 {
		return errHTTPNotFound
	}
	r.URL.Path = "/" + matches[1] + "/export"
	return s.limitRequests(s.authorizeTopicRead(s.handleTopicExport))(w, r, v)
}

func (s *Server) writeExportArchive(ctx context.Context, zw *zip.Writer, topicID string, rng exportTimeRange, stats *exportStats, attachmentBuffer []byte) error {
	readme := fmt.Sprintf(
		"ntfy topic archive export\n\nTopic: %s\nTime range (UTC): %s through %s\nUnix time range: %d through %d\n\n"+
			"messages.json is a JSON array ordered from oldest to newest. Each message includes id, time, title, message/content, priority, tags and all other stored fields.\n"+
			"Server-hosted attachments are under %s/<message-id>/<filename>.\n"+
			"External attachments remain referenced by URL in messages.json.\n",
		topicID,
		rng.start.UTC().Format(time.RFC3339),
		rng.end.UTC().Format(time.RFC3339),
		rng.start.Unix(),
		rng.end.Unix(),
		exportAttachmentsDir,
	)
	readmeEntry, err := zw.Create(exportReadmeEntry)
	if err != nil {
		return err
	}
	if _, err := io.WriteString(readmeEntry, readme); err != nil {
		return err
	}

	messagesEntry, err := zw.Create(exportMessagesEntry)
	if err != nil {
		return err
	}
	if _, err := io.WriteString(messagesEntry, "[\n"); err != nil {
		return err
	}
	jsonEncoder := json.NewEncoder(messagesEntry)
	_, err = s.messageCache.StreamExportMessages(ctx, topicID, rng.start.Unix(), rng.end.Unix(), message.DefaultExportBatchSize, func(m *model.Message) error {
		if stats.messageCount > 0 {
			if _, err := io.WriteString(messagesEntry, ",\n"); err != nil {
				return err
			}
		}
		if err := jsonEncoder.Encode(newExportMessage(m)); err != nil {
			return err
		}
		stats.messageCount++
		return nil
	})
	if err != nil {
		return err
	}
	if _, err := io.WriteString(messagesEntry, "\n]\n"); err != nil {
		return err
	}

	// The second pass keeps attachment references out of memory. It uses the same fixed time
	// cutoff, so messages added while the archive is being generated do not change this export.
	_, err = s.messageCache.StreamExportMessages(ctx, topicID, rng.start.Unix(), rng.end.Unix(), message.DefaultExportBatchSize, func(m *model.Message) error {
		return s.writeExportAttachment(zw, m, stats, attachmentBuffer)
	})
	return err
}

func (s *Server) writeExportAttachment(zw *zip.Writer, m *model.Message, stats *exportStats, copyBuffer []byte) error {
	if m.Attachment == nil {
		return nil
	}
	archivePath := exportAttachmentArchivePath(m)
	if archivePath == "" {
		stats.externalAttachments++
		return nil
	}
	if s.attachment == nil {
		stats.missingAttachments++
		return nil
	}
	reader, _, err := s.attachment.Read(m.ID)
	if err != nil {
		stats.missingAttachments++
		log.Tag(tagTopicExport).Err(err).Field("message_id", m.ID).Warn("Unable to read exported attachment")
		return nil
	}
	defer reader.Close()

	header := &zip.FileHeader{
		Name:     archivePath,
		Method:   zip.Store, // Attachment payloads are usually already compressed; avoid another CPU-heavy pass.
		Modified: time.Unix(m.Time, 0).UTC(),
	}
	header.SetMode(0o600)
	entry, err := zw.CreateHeader(header)
	if err != nil {
		return err
	}
	n, err := io.CopyBuffer(entry, reader, copyBuffer)
	if err != nil {
		return err
	}
	stats.attachmentCount++
	stats.attachmentBytes += n
	return nil
}

func newExportMessage(m *model.Message) exportMessage {
	exported := exportMessage{Message: m.ForJSON()}
	if m.Attachment != nil {
		exported.Attachment = &exportAttachment{
			Attachment:  *m.Attachment,
			ArchivePath: exportAttachmentArchivePath(m),
		}
	}
	return exported
}

func exportAttachmentArchivePath(m *model.Message) string {
	if m.Attachment == nil || !isInternalAttachmentURL(m.Attachment.URL) {
		return ""
	}
	ext := ""
	if u, err := url.Parse(m.Attachment.URL); err == nil {
		ext = path.Ext(u.Path)
	}
	name := sanitizeExportAttachmentName(m.Attachment.Name, ext)
	return path.Join(exportAttachmentsDir, m.ID, name)
}

func isInternalAttachmentURL(rawURL string) bool {
	u, err := url.Parse(rawURL)
	if err != nil {
		return false
	}
	return exportFileURLPathRegex.MatchString(u.Path)
}

func sanitizeExportAttachmentName(name, ext string) string {
	name = strings.TrimSpace(name)
	if name == "" {
		name = "attachment"
	}
	name = path.Base(strings.ReplaceAll(name, "\\", "/"))
	name = exportControlCharRegex.ReplaceAllString(name, "_")
	if name == "" || name == "." || name == ".." {
		name = "attachment"
	}
	if ext != "" {
		ext = strings.ToLower(ext)
		if len(ext) > 17 {
			ext = ext[:17]
		}
		if !strings.EqualFold(path.Ext(name), ext) {
			maxBase := exportMaxNameLength - len(ext)
			name = truncateExportName(name, maxBase)
			name += ext
		} else if len(name) > exportMaxNameLength {
			name = truncateExportName(name, exportMaxNameLength)
		}
	} else if len(name) > exportMaxNameLength {
		name = truncateExportName(name, exportMaxNameLength)
	}
	return name
}

func truncateExportName(name string, maxBytes int) string {
	if maxBytes <= 0 || len(name) <= maxBytes {
		return name
	}
	runes := []rune(name)
	for len(string(runes)) > maxBytes && len(runes) > 0 {
		runes = runes[:len(runes)-1]
	}
	return string(runes)
}

func parseExportTimeRange(r *http.Request, now time.Time) (exportTimeRange, *errHTTP) {
	startRaw := readParam(r, "start", "start_time", "startTime", "from", "since")
	endRaw := readParam(r, "end", "end_time", "endTime", "to", "until")

	startDefault := now.AddDate(0, -3, 0) // The compliance default is the preceding three calendar months.
	start, err := parseExportTime(startRaw, now, startDefault, true)
	if err != nil {
		return exportTimeRange{}, errHTTPBadRequestExportTimeRange.Wrap("invalid start time: %s", err.Error())
	}
	end, err := parseExportTime(endRaw, now, now, false)
	if err != nil {
		return exportTimeRange{}, errHTTPBadRequestExportTimeRange.Wrap("invalid end time: %s", err.Error())
	}
	if start.After(end) {
		return exportTimeRange{}, errHTTPBadRequestExportTimeRange.Wrap("start time is after end time")
	}
	return exportTimeRange{start: start, end: end}, nil
}

func parseExportTime(raw string, now, defaultValue time.Time, isStart bool) (time.Time, error) {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return defaultValue, nil
	}
	switch strings.ToLower(raw) {
	case "now":
		return now.UTC(), nil
	case "all":
		if isStart {
			return time.Unix(0, 0).UTC(), nil
		}
		return now.UTC(), nil
	}
	if seconds, err := strconv.ParseInt(raw, 10, 64); err == nil {
		if seconds > 1_000_000_000_000 { // Milliseconds, not Unix seconds.
			return time.UnixMilli(seconds).UTC(), nil
		}
		return time.Unix(seconds, 0).UTC(), nil
	}
	if t, err := time.Parse(time.RFC3339, raw); err == nil {
		return t.UTC(), nil
	}
	for _, layout := range []string{
		"2006-01-02 15:04:05",
		"2006-01-02T15:04:05",
		"2006/01/02 15:04:05",
		"2006/01/02",
		"2006-01-02",
	} {
		if t, err := time.ParseInLocation(layout, raw, time.UTC); err == nil {
			if layout == "2006-01-02" || layout == "2006/01/02" {
				if !isStart {
					return t.Add(24*time.Hour - time.Second).UTC(), nil
				}
			}
			return t.UTC(), nil
		}
	}
	if duration, err := util.ParseDuration(raw); err == nil {
		if isStart {
			return now.Add(-duration).UTC(), nil
		}
		return now.Add(duration).UTC(), nil
	}
	if months, ok := parseExportMonths(raw); ok {
		if isStart {
			return now.AddDate(0, -months, 0).UTC(), nil
		}
		return now.AddDate(0, months, 0).UTC(), nil
	}
	return time.Time{}, fmt.Errorf("unsupported time %q", raw)
}

func parseExportMonths(raw string) (int, bool) {
	matches := exportMonthsRegex.FindStringSubmatch(strings.ToLower(strings.TrimSpace(raw)))
	if len(matches) != 2 {
		return 0, false
	}
	months, err := strconv.Atoi(matches[1])
	if err != nil || months <= 0 {
		return 0, false
	}
	return months, true
}
