package server

import (
	"hash/fnv"
	"net/http"
	"regexp"
	"sort"
	"strings"
	"sync"
	"time"

	"heckel.io/ntfy/v2/model"
)

const (
	topicStatsShardCount    = 64
	topicStatsHourBuckets   = 25 // Current partial hour plus the previous 24 complete hours
	topicStatsMinuteBuckets = 60 // One bucket per minute for the current and 24h-boundary hour
)

// topicStatsRegistry keeps rolling per-topic publish counters in memory. It is sharded so an admin
// snapshot never blocks all publishers behind one lock.
type topicStatsRegistry struct {
	shards [topicStatsShardCount]topicStatsShard
}

type topicStatsShard struct {
	topics map[string]*topicStats
	mu     sync.RWMutex
}

type topicStats struct {
	bucketHour        time.Time
	bucketMinute      time.Time
	hourMessages      [topicStatsHourBuckets]int64
	hourBytes         [topicStatsHourBuckets]int64
	minuteMessages    [topicStatsMinuteBuckets]int64
	minuteBytes       [topicStatsMinuteBuckets]int64
	rolledOverHour    time.Time
	rolledOverMinutes [topicStatsMinuteBuckets]int64
	rolledOverBytes   [topicStatsMinuteBuckets]int64
}

type topicStatsSnapshot struct {
	topic           string
	messages24h     int64
	trafficBytes24h int64
}

func newTopicStatsRegistry() *topicStatsRegistry {
	r := &topicStatsRegistry{}
	for i := range r.shards {
		r.shards[i].topics = make(map[string]*topicStats)
	}
	return r
}

// handleTopicStats returns a point-in-time snapshot without holding the server-wide topic lock or
// querying the message database.
func (s *Server) handleTopicStats(w http.ResponseWriter, r *http.Request, _ *visitor) error {
	topicID := r.URL.Query().Get("topic")
	pattern := r.URL.Query().Get("pattern")
	var topicPattern *regexp.Regexp
	if topicID != "" && !topicRegex.MatchString(topicID) {
		return errHTTPBadRequestTopicInvalid
	}
	if pattern != "" {
		var err error
		topicPattern, err = regexp.Compile("^" + strings.ReplaceAll(pattern, "*", ".*") + "$")
		if err != nil {
			return errHTTPBadRequest.Wrap("topic pattern invalid")
		}
	}
	now := time.Now()
	s.topicStats.Prune(now)
	publishStats := s.topicStats.Snapshot(now)
	byTopic := make(map[string]topicStatsSnapshot, len(publishStats))
	for _, stats := range publishStats {
		byTopic[stats.topic] = stats
	}

	topics := s.allTopics()
	response := make([]*apiTopicStatsResponse, 0, len(topics))
	for _, t := range topics {
		if topicID != "" && t.ID != topicID {
			continue
		}
		if topicPattern != nil && !topicPattern.MatchString(t.ID) {
			continue
		}
		stats := byTopic[t.ID]
		response = append(response, &apiTopicStatsResponse{
			Topic:           t.ID,
			Subscribers:     int64(t.SubscribersCount()),
			Messages24h:     stats.messages24h,
			TrafficBytes24h: stats.trafficBytes24h,
		})
	}
	if topicID != "" && len(response) == 0 {
		if stats, ok := byTopic[topicID]; ok {
			response = append(response, &apiTopicStatsResponse{
				Topic:           topicID,
				Messages24h:     stats.messages24h,
				TrafficBytes24h: stats.trafficBytes24h,
			})
		}
	}
	return s.writeJSON(w, response)
}

// RecordPublish adds one published message and its publisher-controlled byte size to the rolling
// 24-hour window. Control and poll-request events are not counted as topic messages.
func (r *topicStatsRegistry) RecordPublish(m *model.Message, now time.Time) {
	if m.Event != model.MessageEvent {
		return
	}
	hour := now.Truncate(time.Hour)
	minute := now.Truncate(time.Minute)
	shard := r.shardFor(m.Topic)
	shard.mu.Lock()
	defer shard.mu.Unlock()
	stats := shard.topics[m.Topic]
	if stats == nil {
		stats = &topicStats{bucketHour: hour, bucketMinute: hour}
		shard.topics[m.Topic] = stats
	}
	stats.advance(hour, minute)
	size := int64(m.Size())
	if m.Attachment != nil {
		size += m.Attachment.Size
	}
	minuteIndex := int(minute.Sub(hour) / time.Minute)
	stats.hourMessages[0]++
	stats.hourBytes[0] += size
	stats.minuteMessages[minuteIndex]++
	stats.minuteBytes[minuteIndex] += size
}

// Snapshot returns current rolling counters for all topics that published within the retained
// window, sorted by topic ID. Hour buckets do the bulk aggregation; the boundary hour's minute
// buckets correct the partial hour at the 24-hour edge.
func (r *topicStatsRegistry) Snapshot(now time.Time) []topicStatsSnapshot {
	snapshots := make([]topicStatsSnapshot, 0)
	for i := range r.shards {
		shard := &r.shards[i]
		shard.mu.RLock()
		for id, stats := range shard.topics {
			messages, traffic := stats.total(now)
			if messages > 0 || traffic > 0 {
				snapshots = append(snapshots, topicStatsSnapshot{
					topic:           id,
					messages24h:     messages,
					trafficBytes24h: traffic,
				})
			}
		}
		shard.mu.RUnlock()
	}
	sort.Slice(snapshots, func(i, j int) bool {
		return snapshots[i].topic < snapshots[j].topic
	})
	return snapshots
}

// Prune forgets topics whose retained buckets are all outside the rolling window.
func (r *topicStatsRegistry) Prune(now time.Time) {
	cutoff := now.Truncate(time.Hour).Add(-time.Duration(topicStatsHourBuckets-1) * time.Hour)
	for i := range r.shards {
		shard := &r.shards[i]
		shard.mu.Lock()
		for id, stats := range shard.topics {
			if stats.bucketHour.Before(cutoff) {
				delete(shard.topics, id)
			}
		}
		shard.mu.Unlock()
	}
}

func (r *topicStatsRegistry) shardFor(topic string) *topicStatsShard {
	h := fnv.New32a()
	_, _ = h.Write([]byte(topic))
	return &r.shards[int(h.Sum32()%topicStatsShardCount)]
}

func (s *topicStats) advance(hour, minute time.Time) {
	if s.bucketHour.Equal(hour) {
		s.advanceMinutes(minute)
		return
	}
	delta := int(hour.Sub(s.bucketHour) / time.Hour)
	if delta <= 0 || delta >= topicStatsHourBuckets {
		*s = topicStats{bucketHour: hour, bucketMinute: minute}
		return
	}
	shiftBuckets(s.hourMessages[:], delta)
	shiftBuckets(s.hourBytes[:], delta)
	if delta == 1 {
		s.rolledOverHour = s.bucketMinute.Truncate(time.Hour)
		s.rolledOverMinutes = [topicStatsMinuteBuckets]int64{}
		s.rolledOverBytes = [topicStatsMinuteBuckets]int64{}
		copy(s.rolledOverMinutes[:], s.minuteMessages[:])
		copy(s.rolledOverBytes[:], s.minuteBytes[:])
	} else {
		s.rolledOverHour = time.Time{}
		s.rolledOverMinutes = [topicStatsMinuteBuckets]int64{}
		s.rolledOverBytes = [topicStatsMinuteBuckets]int64{}
	}
	s.minuteMessages = [topicStatsMinuteBuckets]int64{}
	s.minuteBytes = [topicStatsMinuteBuckets]int64{}
	s.bucketHour = hour
	s.bucketMinute = minute
}

func (s *topicStats) advanceMinutes(minute time.Time) {
	if s.bucketMinute.Equal(minute) {
		return
	}
	if minute.Before(s.bucketMinute) {
		s.minuteMessages = [topicStatsMinuteBuckets]int64{}
		s.minuteBytes = [topicStatsMinuteBuckets]int64{}
	}
	s.bucketMinute = minute
}

func shiftBuckets(buckets []int64, delta int) {
	for i := len(buckets) - 1; i >= delta; i-- {
		buckets[i] = buckets[i-delta]
	}
	for i := 0; i < delta; i++ {
		buckets[i] = 0
	}
}

func (s *topicStats) total(now time.Time) (messages, bytes int64) {
	hourCutoff := now.Add(-24 * time.Hour).Truncate(time.Hour)
	oldestHour := s.bucketHour
	for i := 0; i < topicStatsHourBuckets; i++ {
		hour := oldestHour.Add(time.Duration(i) * time.Hour)
		if hour.Before(hourCutoff) {
			continue
		}
		messages += s.hourMessages[i]
		bytes += s.hourBytes[i]
		if hour.Equal(hourCutoff) && s.rolledOverHour.Equal(hour) {
			cutoffMinute := now.Add(-24 * time.Hour).Truncate(time.Minute)
			for i := 0; i < cutoffMinute.Minute(); i++ {
				messages -= s.rolledOverMinutes[i]
				bytes -= s.rolledOverBytes[i]
			}
		}
	}
	return messages, bytes
}
