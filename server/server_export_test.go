package server

import (
	"archive/zip"
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"heckel.io/ntfy/v2/model"
	"heckel.io/ntfy/v2/user"
	"heckel.io/ntfy/v2/util"
)

func TestServer_TopicExportZipWithMessagesAndAttachments(t *testing.T) {
	forEachBackend(t, func(t *testing.T, databaseURL string) {
		cfg := newTestConfig(t, databaseURL)
		s := newTestServer(t, cfg)
		const topic = "compliance-export"

		plain := request(t, s, http.MethodPut, "/"+topic, "first content", map[string]string{
			"Title":      "First title",
			"X-Priority": "4",
		})
		require.Equal(t, http.StatusOK, plain.Code, plain.Body.String())
		plainMsg := toMessage(t, plain.Body.String())

		attachmentContent := "export attachment bytes"
		attachmentResponse := request(t, s, http.MethodPut, "/"+topic+"?filename=report.txt", attachmentContent, map[string]string{
			"Title":      "Attachment title",
			"X-Priority": "5",
		})
		require.Equal(t, http.StatusOK, attachmentResponse.Code, attachmentResponse.Body.String())
		attachmentMsg := toMessage(t, attachmentResponse.Body.String())
		require.NotNil(t, attachmentMsg.Attachment)
		require.FileExists(t, filepath.Join(cfg.AttachmentCacheDir, attachmentMsg.ID))

		now := time.Now().Unix()
		oldMessage := model.NewDefaultMessage(topic, "older than three months")
		oldMessage.ID = model.GenerateMessageID()
		oldMessage.Title = "Old title"
		oldMessage.Priority = 1
		oldMessage.Time = now - 100*24*3600
		recentMessage := model.NewDefaultMessage(topic, "within three months")
		recentMessage.ID = model.GenerateMessageID()
		recentMessage.Title = "Recent title"
		recentMessage.Priority = 2
		recentMessage.Time = now - 2*24*3600
		require.NoError(t, s.messageCache.AddMessages([]*model.Message{oldMessage, recentMessage}))

		response := request(t, s, http.MethodGet, "/"+topic+"/export", "", nil)
		require.Equal(t, http.StatusOK, response.Code, response.Body.String())
		require.Equal(t, "application/zip", response.Header().Get("Content-Type"))
		require.Contains(t, response.Header().Get("Content-Disposition"), `attachment; filename="ntfy-`+topic+`-export-`)

		zr, err := zip.NewReader(bytes.NewReader(response.Body.Bytes()), int64(response.Body.Len()))
		require.NoError(t, err)

		messagesJSON := readZipEntry(t, zr, "messages.json")
		var exported []model.Message
		require.NoError(t, json.Unmarshal(messagesJSON, &exported))
		require.Len(t, exported, 3) // Plain, attachment, and recent direct message; the 100-day-old row is outside the default range.

		byID := make(map[string]model.Message, len(exported))
		var previousTime int64
		for _, m := range exported {
			require.GreaterOrEqual(t, m.Time, previousTime)
			previousTime = m.Time
			byID[m.ID] = m
		}

		gotPlain, ok := byID[plainMsg.ID]
		require.True(t, ok)
		require.Equal(t, "First title", gotPlain.Title)
		require.Equal(t, "first content", gotPlain.Message)
		require.Equal(t, 4, gotPlain.Priority)
		require.Greater(t, gotPlain.Time, int64(0))

		gotRecent, ok := byID[recentMessage.ID]
		require.True(t, ok)
		require.Equal(t, "Recent title", gotRecent.Title)
		require.Equal(t, 2, gotRecent.Priority)

		_, oldPresent := byID[oldMessage.ID]
		require.False(t, oldPresent)

		var rawMessages []struct {
			ID         string `json:"id"`
			Attachment *struct {
				Name        string `json:"name"`
				ArchivePath string `json:"archive_path"`
			} `json:"attachment"`
		}
		require.NoError(t, json.Unmarshal(messagesJSON, &rawMessages))
		var archivePath string
		for _, m := range rawMessages {
			if m.ID == attachmentMsg.ID && m.Attachment != nil {
				require.Equal(t, "report.txt", m.Attachment.Name)
				archivePath = m.Attachment.ArchivePath
			}
		}
		require.NotEmpty(t, archivePath)
		require.Contains(t, archivePath, "attachments/"+attachmentMsg.ID+"/")
		attachmentBytes := readZipEntry(t, zr, archivePath)
		require.Equal(t, attachmentContent, string(attachmentBytes))

		manifestJSON := readZipEntry(t, zr, "manifest.json")
		var manifest exportManifest
		require.NoError(t, json.Unmarshal(manifestJSON, &manifest))
		require.Equal(t, topic, manifest.Topic)
		require.Equal(t, 3, manifest.MessageCount)
		require.Equal(t, 1, manifest.AttachmentCount)
		require.Equal(t, int64(len(attachmentContent)), manifest.AttachmentBytes)
		require.GreaterOrEqual(t, manifest.StartTime, now-93*24*3600)
		require.LessOrEqual(t, manifest.StartTime, time.Now().AddDate(0, -3, 0).Unix()+60)
	})
}

func TestServer_TopicExportExplicitTimeRangeIsOrderedAndInclusive(t *testing.T) {
	forEachBackend(t, func(t *testing.T, databaseURL string) {
		s := newTestServer(t, newTestConfig(t, databaseURL))
		const topic = "range-topic"
		base := time.Now().Unix()
		start := base - 10*24*3600
		end := base - 2*24*3600

		before := newExportTestMessage(topic, "before", start-1, 1)
		atStart := newExportTestMessage(topic, "at start", start, 2)
		middle := newExportTestMessage(topic, "middle", start+2*3600, 3)
		atEnd := newExportTestMessage(topic, "at end", end, 4)
		after := newExportTestMessage(topic, "after", end+1, 5)
		require.NoError(t, s.messageCache.AddMessages([]*model.Message{before, atStart, middle, atEnd, after}))

		url := fmt.Sprintf("/%s/export?start=%d&end=%d", topic, start, end)
		response := request(t, s, http.MethodGet, url, "", nil)
		require.Equal(t, http.StatusOK, response.Code, response.Body.String())

		zr, err := zip.NewReader(bytes.NewReader(response.Body.Bytes()), int64(response.Body.Len()))
		require.NoError(t, err)
		messagesJSON := readZipEntry(t, zr, "messages.json")
		var messages []model.Message
		require.NoError(t, json.Unmarshal(messagesJSON, &messages))
		require.Equal(t, []string{atStart.ID, middle.ID, atEnd.ID}, []string{
			messages[0].ID, messages[1].ID, messages[2].ID,
		})
		require.Equal(t, "at start", messages[0].Title)
		require.Equal(t, "middle", messages[1].Message)
		require.Equal(t, 4, messages[2].Priority)
	})
}

func TestServer_TopicExportSupportsAliasesAndTimeFormats(t *testing.T) {
	s := newTestServer(t, newTestConfig(t, ""))
	const topic = "alias-topic"
	msg := newExportTestMessage(topic, "alias message", time.Now().Unix(), 3)
	require.NoError(t, s.messageCache.AddMessages([]*model.Message{msg}))

	for _, path := range []string{
		"/" + topic + "/archive?from=1&to=9999999999",
		"/" + topic + "/export.zip?start=0&end=9999999999",
		"/v1/topics/" + topic + "/export?start_time=0&end_time=9999999999",
		"/api/v1/topics/" + topic + "/archive?start=" + url.QueryEscape(time.Now().Add(-time.Hour).UTC().Format(time.RFC3339)) + "&end=now",
		"/api/topics/" + topic + "/export?start=0&end=9999999999",
	} {
		response := request(t, s, http.MethodGet, path, "", nil)
		require.Equal(t, http.StatusOK, response.Code, "path %s: %s", path, response.Body.String())
		zr, err := zip.NewReader(bytes.NewReader(response.Body.Bytes()), int64(response.Body.Len()))
		require.NoError(t, err, "path %s", path)
		messagesJSON := readZipEntry(t, zr, "messages.json")
		var messages []model.Message
		require.NoError(t, json.Unmarshal(messagesJSON, &messages), "path %s", path)
		require.Len(t, messages, 1, "path %s", path)
		require.Equal(t, msg.ID, messages[0].ID, "path %s", path)
	}
}

func TestServer_TopicExportInvalidTimeRange(t *testing.T) {
	s := newTestServer(t, newTestConfig(t, ""))
	response := request(t, s, http.MethodGet, "/mytopic/export?start=not-a-time", "", nil)
	require.Equal(t, http.StatusBadRequest, response.Code)
	err := toHTTPError(t, response.Body.String())
	require.Equal(t, 40070, err.Code)

	response = request(t, s, http.MethodGet, "/mytopic/export?start=100&end=50", "", nil)
	require.Equal(t, http.StatusBadRequest, response.Code)
}

func TestServer_TopicExportRequiresReadPermission(t *testing.T) {
	cfg := newTestConfigWithAuthFile(t, "")
	cfg.AuthDefault = user.PermissionDenyAll
	s := newTestServer(t, cfg)
	require.NoError(t, s.userManager.AddUser("reader", "reader-pass", user.RoleUser, false))
	require.NoError(t, s.userManager.AllowAccess("reader", "secret-topic", user.PermissionRead))

	// Without credentials the reserved topic is denied when an auth file is configured and the
	// default access is not read.
	response := request(t, s, http.MethodGet, "/secret-topic/export", "", nil)
	require.Equal(t, http.StatusForbidden, response.Code)

	response = request(t, s, http.MethodGet, "/secret-topic/export", "", map[string]string{
		"Authorization": util.BasicAuth("reader", "reader-pass"),
	})
	require.Equal(t, http.StatusOK, response.Code, response.Body.String())
}

func newExportTestMessage(topic, body string, timestamp int64, priority int) *model.Message {
	m := model.NewDefaultMessage(topic, body)
	m.ID = model.GenerateMessageID()
	m.Title = body
	m.Time = timestamp
	m.Priority = priority
	return m
}

func readZipEntry(t *testing.T, zr *zip.Reader, name string) []byte {
	t.Helper()
	for _, file := range zr.File {
		if file.Name == name || strings.HasPrefix(file.Name, name+"/") {
			rc, err := file.Open()
			require.NoError(t, err)
			defer rc.Close()
			data, err := io.ReadAll(rc)
			require.NoError(t, err)
			return data
		}
	}
	require.FailNow(t, "zip entry not found", name)
	return nil
}
