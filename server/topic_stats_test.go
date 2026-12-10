package server

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"heckel.io/ntfy/v2/model"
)

func TestTopicStatsRegistry_RollingWindow(t *testing.T) {
	now := time.Date(2026, 12, 10, 10, 30, 0, 0, time.UTC)
	registry := newTopicStatsRegistry()

	registry.RecordPublish(model.NewDefaultMessage("mytopic", "recent"), now.Add(-(23*time.Hour + 31*time.Minute)))
	registry.RecordPublish(model.NewDefaultMessage("other", "current"), now)
	registry.RecordPublish(model.NewPollRequestMessage("mytopic", "poll-id"), now)

	snapshots := registry.Snapshot(now)
	require.Len(t, snapshots, 2)
	require.Equal(t, "mytopic", snapshots[0].topic)
	require.Equal(t, int64(1), snapshots[0].messages24h)
	require.Equal(t, int64(model.NewDefaultMessage("mytopic", "recent").Size()), snapshots[0].trafficBytes24h)
	require.Equal(t, "other", snapshots[1].topic)
	require.Equal(t, int64(1), snapshots[1].messages24h)
}

func TestTopicStatsRegistry_RollsHourBuckets(t *testing.T) {
	start := time.Date(2026, 12, 10, 10, 0, 0, 0, time.UTC)
	registry := newTopicStatsRegistry()

	registry.RecordPublish(model.NewDefaultMessage("mytopic", "old"), start)
	registry.RecordPublish(model.NewDefaultMessage("mytopic", "new"), start.Add(3*time.Hour))

	stats := registry.shardFor("mytopic").topics["mytopic"]
	require.Equal(t, start.Add(3*time.Hour).Truncate(time.Hour), stats.bucketHour)
	require.Equal(t, int64(1), stats.hourMessages[0])
	require.Equal(t, int64(1), stats.hourMessages[3])

	snapshots := registry.Snapshot(start.Add(3 * time.Hour))
	require.Len(t, snapshots, 1)
	require.Equal(t, int64(2), snapshots[0].messages24h)
}

func TestTopicStatsRegistry_CountsCurrentHourWithinWindow(t *testing.T) {
	now := time.Date(2026, 12, 10, 10, 30, 0, 0, time.UTC)
	registry := newTopicStatsRegistry()

	registry.RecordPublish(model.NewDefaultMessage("mytopic", "old"), now.Add(-20*time.Minute))
	registry.RecordPublish(model.NewDefaultMessage("mytopic", "new"), now)

	snapshots := registry.Snapshot(now)
	require.Len(t, snapshots, 1)
	require.Equal(t, int64(2), snapshots[0].messages24h)
}

func TestTopicStatsRegistry_RolloverKeepsBoundaryMinutes(t *testing.T) {
	now := time.Date(2026, 12, 10, 10, 30, 0, 0, time.UTC)
	registry := newTopicStatsRegistry()

	registry.RecordPublish(model.NewDefaultMessage("mytopic", "boundary"), now.Add(-50*time.Minute))
	registry.RecordPublish(model.NewDefaultMessage("mytopic", "new"), now)

	stats := registry.shardFor("mytopic").topics["mytopic"]
	require.Equal(t, time.Date(2026, 12, 10, 9, 0, 0, 0, time.UTC), stats.rolledOverHour)
	require.Equal(t, int64(1), stats.rolledOverMinutes[40])

	snapshots := registry.Snapshot(now)
	require.Len(t, snapshots, 1)
	require.Equal(t, int64(2), snapshots[0].messages24h)
}

func TestTopicStats_SubtractsPreviousHourMinutesOutsideWindow(t *testing.T) {
	now := time.Date(2026, 12, 10, 10, 30, 0, 0, time.UTC)
	previousHour := time.Date(2026, 12, 9, 10, 0, 0, 0, time.UTC)
	stats := &topicStats{
		bucketHour:     now.Truncate(time.Hour).Add(-time.Duration(topicStatsHourBuckets-1) * time.Hour),
		bucketMinute:   now.Truncate(time.Minute),
		rolledOverHour: previousHour,
	}
	stats.hourMessages[24] = 1
	stats.hourMessages[0] = 2
	stats.rolledOverMinutes[20] = 1
	stats.rolledOverMinutes[40] = 1

	messages, _ := stats.total(now)
	require.Equal(t, int64(2), messages) // The previous hour contributes only 09:40, not 09:20
}

func TestTopic_PollingSubscribers(t *testing.T) {
	topic := newTopic("mytopic")
	require.Zero(t, topic.SubscribersCount())

	topic.BeginPoll()
	require.Equal(t, 1, topic.SubscribersCount())

	topic.Subscribe(func(*visitor, *model.Message) error { return nil }, nil, func() {})
	require.Equal(t, 2, topic.SubscribersCount())

	topic.EndPoll()
	require.Equal(t, 1, topic.SubscribersCount())
}
