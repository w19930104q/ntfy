package message_test

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"
	"heckel.io/ntfy/v2/message"
	"heckel.io/ntfy/v2/model"
)

func TestCache_StreamExportMessagesKeysetPagination(t *testing.T) {
	s := newSqliteTestStore(t)
	const topic = "export-pagination"
	const timestamp int64 = 1_700_000_000
	const total = 25

	expectedIDs := make([]string, 0, total)
	batch := make([]*model.Message, 0, total)
	for i := 0; i < total; i++ {
		m := model.NewDefaultMessage(topic, "same-second message")
		m.ID = model.GenerateMessageID()
		m.Time = timestamp
		m.Title = "same timestamp"
		m.Priority = i % 5
		expectedIDs = append(expectedIDs, m.ID)
		batch = append(batch, m)
	}
	otherTime := model.NewDefaultMessage(topic, "outside range")
	otherTime.ID = model.GenerateMessageID()
	otherTime.Time = timestamp + 1
	otherTopic := model.NewDefaultMessage("other-topic", "other topic")
	otherTopic.ID = model.GenerateMessageID()
	otherTopic.Time = timestamp
	require.NoError(t, s.AddMessages(append(batch, otherTime, otherTopic)))

	var gotIDs []string
	count, err := s.StreamExportMessages(context.Background(), topic, timestamp, timestamp, 7, func(m *model.Message) error {
		require.Equal(t, timestamp, m.Time)
		gotIDs = append(gotIDs, m.ID)
		return nil
	})
	require.NoError(t, err)
	require.Equal(t, total, count)
	require.Equal(t, expectedIDs, gotIDs)
}

func TestCache_StreamExportMessagesRejectsInvalidRange(t *testing.T) {
	s := newSqliteTestStore(t)
	_, err := s.StreamExportMessages(context.Background(), "topic", 10, 5, message.DefaultExportBatchSize, func(*model.Message) error {
		t.Fatal("callback must not be called")
		return nil
	})
	require.Error(t, err)
}
