package message_test

import (
	"errors"
	"fmt"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"heckel.io/ntfy/v2/message"
	"heckel.io/ntfy/v2/model"
)

func TestCache_MessageEditRecall_ConcurrentOrdering(t *testing.T) {
	c, err := message.NewSQLiteStore(filepath.Join(t.TempDir(), "cache.db"), "", time.Hour, 0, 0, false)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, c.Close()) })

	original := model.NewDefaultMessage("mytopic", "original body")
	original.Title = "Original title"
	require.NoError(t, c.AddMessage(original))

	const workers = 12
	var wg sync.WaitGroup
	var successfulEdits, blockedEdits, successfulRecalls atomic.Int64
	errCh := make(chan error, workers*2)

	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			title := fmt.Sprintf("edit title %d", i)
			body := fmt.Sprintf("edit body %d", i)
			_, _, err := c.EditMessage(message.MessageMutationRequest{
				Topic:       "mytopic",
				MessageID:   original.ID,
				ActorSender: "9.9.9.9",
				Title:       &title,
				Message:     &body,
			})
			if err == nil {
				successfulEdits.Add(1)
			} else if errors.Is(err, message.ErrMessageRecalled) {
				blockedEdits.Add(1)
			} else {
				errCh <- err
			}
		}(i)
	}
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			_, _, err := c.RecallMessage(message.MessageMutationRequest{
				Topic:       "mytopic",
				MessageID:   original.ID,
				ActorSender: "9.9.9.9",
			})
			if err == nil {
				successfulRecalls.Add(1)
			} else {
				errCh <- err
			}
		}()
	}

	wg.Wait()
	close(errCh)
	for err := range errCh {
		require.NoError(t, err)
	}

	history, err := c.MessageHistory("mytopic", original.ID)
	require.NoError(t, err)
	require.Equal(t, "recalled", history.Status)
	require.Equal(t, successfulEdits.Load()+1, int64(len(history.Revisions)))
	require.Equal(t, successfulRecalls.Load(), int64(workers)) // Repeated recalls are idempotent

	// Versions are contiguous and each revision's before snapshot is the previous after state.
	for i, rev := range history.Revisions {
		require.Equal(t, i+1, rev.Version)
		if i > 0 {
			previous := history.Revisions[i-1]
			require.Equal(t, previous.Title, rev.PreviousTitle)
			require.Equal(t, previous.Message, rev.PreviousMessage)
		}
	}
	last := history.Revisions[len(history.Revisions)-1]
	require.Equal(t, model.MessageRecallEvent, last.Type)
	for _, rev := range history.Revisions[:len(history.Revisions)-1] {
		require.Equal(t, model.MessageEditEvent, rev.Type)
	}
	require.Empty(t, last.Message)

	messages, err := c.Messages("mytopic", model.SinceAllMessages, false)
	require.NoError(t, err)
	require.Len(t, messages, 1)
	require.Equal(t, model.MessageRecallEvent, messages[0].Event)
	require.Equal(t, original.ID, messages[0].TargetID)
	require.Empty(t, messages[0].Message)
}

func TestCache_MessageEditHistory_PreservesBeforeAndAfter(t *testing.T) {
	c := newSqliteTestStore(t)
	original := model.NewDefaultMessage("mytopic", "old body")
	original.Title = "old title"
	require.NoError(t, c.AddMessage(original))

	newTitle, newBody := "new title", "new body"
	event, rev, err := c.EditMessage(message.MessageMutationRequest{
		Topic:       "mytopic",
		MessageID:   original.ID,
		ActorSender: "9.9.9.9",
		ActorUser:   "user-1",
		Title:       &newTitle,
		Message:     &newBody,
	})
	require.NoError(t, err)
	require.Equal(t, model.MessageEditEvent, event.Event)
	require.Equal(t, 1, event.Revision)
	require.Equal(t, 1, rev.Version)

	history, err := c.MessageHistory("mytopic", original.ID)
	require.NoError(t, err)
	require.Equal(t, "active", history.Status)
	require.Len(t, history.Revisions, 1)
	require.Equal(t, "old title", history.Revisions[0].PreviousTitle)
	require.Equal(t, "old body", history.Revisions[0].PreviousMessage)
	require.Equal(t, "new title", history.Revisions[0].Title)
	require.Equal(t, "new body", history.Revisions[0].Message)
	require.Equal(t, "user-1", history.Revisions[0].ActorUser)

	messages, err := c.Messages("mytopic", model.SinceAllMessages, false)
	require.NoError(t, err)
	require.Len(t, messages, 1)
	require.Equal(t, model.MessageEditEvent, messages[0].Event)
	require.Equal(t, "new body", messages[0].Message)
}
