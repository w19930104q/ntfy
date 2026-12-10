package message

import (
	"database/sql"
	"errors"
	"fmt"
	"net/netip"
	"strings"
	"time"

	"heckel.io/ntfy/v2/db"
	"heckel.io/ntfy/v2/model"
	"heckel.io/ntfy/v2/util"
)

// ErrMessageRecalled is returned when an edit targets a message that was already recalled.
var ErrMessageRecalled = errors.New("message has been recalled")

// MessageMutationRequest describes an edit or recall against one original message.
type MessageMutationRequest struct {
	Topic       string
	MessageID   string
	ActorSender string
	ActorUser   string

	// Title and Message are nil for recall. For an edit, nil fields keep the current value;
	// non-nil values replace it, including an explicitly empty title.
	Title   *string
	Message *string
}

type mutationOutcome struct {
	event    *model.Message
	revision *model.MessageRevision
}

// EditMessage creates a new revision and a message_edit event for an existing message.
func (c *Cache) EditMessage(req MessageMutationRequest) (*model.Message, *model.MessageRevision, error) {
	return c.mutateMessage(model.MessageEditEvent, req)
}

// RecallMessage creates a tombstone revision and a message_recall event. Repeating a recall is
// idempotent and returns the original recall event.
func (c *Cache) RecallMessage(req MessageMutationRequest) (*model.Message, *model.MessageRevision, error) {
	return c.mutateMessage(model.MessageRecallEvent, req)
}

// MessageHistory returns every retained revision, oldest first.
func (c *Cache) MessageHistory(topic, messageID string) (*model.MessageEditHistory, error) {
	revisions := make([]*model.MessageRevision, 0)
	querySQLite := `
		SELECT revision_id, topic, message_id, sequence_id, version, kind, created_at,
		       previous_title, previous_message, title, message, actor_user
		FROM message_revisions
		WHERE topic = ? AND message_id = ?
		ORDER BY version ASC
	`
	queryPostgres := `
		SELECT revision_id, topic, message_id, sequence_id, version, kind, created_at,
		       previous_title, previous_message, title, message, actor_user
		FROM message_revisions
		WHERE topic = $1 AND message_id = $2
		ORDER BY version ASC
	`
	query := querySQLite
	if c.mu == nil {
		query = queryPostgres
	}
	rows, err := c.db.ReadOnly().Query(query, topic, messageID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	for rows.Next() {
		var rev model.MessageRevision
		var actorUser string
		if err := rows.Scan(
			&rev.ID, &rev.Topic, &rev.MessageID, &rev.SequenceID, &rev.Version, &rev.Type, &rev.Time,
			&rev.PreviousTitle, &rev.PreviousMessage, &rev.Title, &rev.Message, &actorUser,
		); err != nil {
			return nil, err
		}
		rev.ActorUser = actorUser
		rev.Before = &model.MessageSnapshot{Title: rev.PreviousTitle, Message: rev.PreviousMessage}
		rev.After = &model.MessageSnapshot{Title: rev.Title, Message: rev.Message}
		revisions = append(revisions, &rev)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}

	target, err := c.MessageInTopic(topic, messageID)
	if err != nil {
		return nil, err
	}
	history := &model.MessageEditHistory{
		Topic:          topic,
		MessageID:      messageID,
		SequenceID:     target.SequenceID,
		Status:         "active",
		CurrentVersion: 0,
		Current:        &model.MessageSnapshot{Title: target.Title, Message: target.Message},
		Revisions:      revisions,
	}
	if len(revisions) > 0 {
		last := revisions[len(revisions)-1]
		history.CurrentVersion = last.Version
		history.SequenceID = last.SequenceID
		history.Current = &model.MessageSnapshot{Title: last.Title, Message: last.Message}
		if last.Type == model.MessageRecallEvent {
			history.Status = "recalled"
		}
	}
	return history, nil
}

// MessageInTopic returns a message by its unique ID within a topic, including rows superseded by
// an edit or recall.
func (c *Cache) MessageInTopic(topic, messageID string) (*model.Message, error) {
	columns := c.mutationSelectColumns()
	query := fmt.Sprintf("SELECT %s FROM messages WHERE topic = ? AND mid = ? LIMIT 1", columns)
	if c.mu == nil {
		query = fmt.Sprintf("SELECT %s FROM message WHERE topic = $1 AND mid = $2 LIMIT 1", columns)
	}
	rows, err := c.db.ReadOnly().Query(query, topic, messageID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	if !rows.Next() {
		return nil, model.ErrMessageNotFound
	}
	return readMessage(rows)
}

func (c *Cache) mutateMessage(kind string, req MessageMutationRequest) (*model.Message, *model.MessageRevision, error) {
	if kind != model.MessageEditEvent && kind != model.MessageRecallEvent {
		return nil, nil, model.ErrUnexpectedMessageType
	}
	if req.Topic == "" || req.MessageID == "" {
		return nil, nil, model.ErrMessageNotFound
	}

	c.mutationMu.Lock()
	defer c.mutationMu.Unlock()
	c.maybeLock()
	defer c.maybeUnlock()

	outcome, err := db.QueryTx(c.db, func(tx *sql.Tx) (*mutationOutcome, error) {
		placeholder := func(n int) string {
			if c.mu != nil {
				return "?"
			}
			return fmt.Sprintf("$%d", n)
		}

		targetQuery := fmt.Sprintf(
			"SELECT %s, id FROM messages WHERE topic = %s AND mid = %s AND event = 'message' AND published = 1",
			c.mutationSelectColumns(), placeholder(1), placeholder(2),
		)
		if c.mu == nil {
			targetQuery = fmt.Sprintf(
				"SELECT %s, id FROM message WHERE topic = $1 AND mid = $2 AND event = 'message' AND published = TRUE FOR UPDATE",
				c.mutationSelectColumns(),
			)
		}
		rows, err := tx.Query(targetQuery, req.Topic, req.MessageID)
		if err != nil {
			return nil, err
		}
		if !rows.Next() {
			rows.Close()
			return nil, model.ErrMessageNotFound
		}
		var targetRowID int64
		target, err := readMessage(rows, &targetRowID)
		rows.Close()
		if err != nil {
			return nil, err
		}

		latestQuery := fmt.Sprintf(
			"SELECT %s, id FROM messages WHERE topic = %s AND target_id = %s AND event IN ('message_edit', 'message_recall') ORDER BY id DESC LIMIT 1",
			c.mutationSelectColumns(), placeholder(1), placeholder(2),
		)
		if c.mu == nil {
			latestQuery = fmt.Sprintf(
				"SELECT %s, id FROM message WHERE topic = $1 AND target_id = $2 AND event IN ('message_edit', 'message_recall') ORDER BY id DESC LIMIT 1",
				c.mutationSelectColumns(),
			)
		}
		rows, err = tx.Query(latestQuery, req.Topic, req.MessageID)
		if err != nil {
			return nil, err
		}
		var latest *model.Message
		var latestRowID int64
		if rows.Next() {
			latest, err = readMessage(rows, &latestRowID)
			if err != nil {
				rows.Close()
				return nil, err
			}
		}
		rows.Close()

		currentTitle, currentMessage := target.Title, target.Message
		version := 0
		if latest != nil {
			version = latest.Revision
			switch latest.Event {
			case model.MessageEditEvent:
				currentTitle, currentMessage = latest.Title, latest.Message
			case model.MessageRecallEvent:
				if kind == model.MessageEditEvent {
					return nil, ErrMessageRecalled
				}
				rev, err := c.revisionByEventIDTx(tx, latest.ID)
				if err != nil {
					return nil, err
				}
				return &mutationOutcome{event: latest, revision: rev}, nil
			}
		}

		newTitle, newMessage := currentTitle, currentMessage
		if kind == model.MessageRecallEvent {
			newTitle, newMessage = "", ""
		} else {
			if req.Title != nil {
				newTitle = util.SanitizeUTF8(*req.Title)
			}
			if req.Message != nil {
				newMessage = util.SanitizeUTF8(*req.Message)
			}
			if strings.TrimSpace(newMessage) == "" {
				return nil, errors.New("edited message content must not be empty")
			}
			if newTitle == currentTitle && newMessage == currentMessage {
				event := target
				if latest != nil && latest.Event == model.MessageEditEvent {
					event = latest
				}
				return &mutationOutcome{event: event}, nil
			}
		}

		event := model.NewMessage(kind, req.Topic, newMessage)
		event.Title = newTitle
		event.SequenceID = target.SequenceID
		event.TargetID = target.ID
		event.Revision = version + 1
		event.Time = time.Now().Unix()
		event.Expires = target.Expires
		event.ContentType = target.ContentType
		event.User = req.ActorUser
		if sender, err := netip.ParseAddr(req.ActorSender); err == nil {
			event.Sender = sender
		}
		event.SanitizeUTF8()

		// Mark the original row and every earlier revision row invalid before inserting the
		// new current event. Replay queries exclude invalid rows, so cached readers converge
		// on this event without serving stale title/body.
		invalidateQuery := fmt.Sprintf(
			"UPDATE messages SET invalid = 1 WHERE topic = %s AND (mid = %s OR target_id = %s)",
			placeholder(1), placeholder(2), placeholder(3),
		)
		if c.mu == nil {
			invalidateQuery = "UPDATE message SET invalid = TRUE WHERE topic = $1 AND (mid = $2 OR target_id = $3)"
		}
		if _, err := tx.Exec(invalidateQuery, req.Topic, target.ID, target.ID); err != nil {
			return nil, err
		}

		if err := c.queries.insertMessages(tx, []*model.Message{event}); err != nil {
			return nil, err
		}

		rev := &model.MessageRevision{
			ID:              event.ID,
			MessageID:       target.ID,
			SequenceID:      target.SequenceID,
			Version:         event.Revision,
			Type:            kind,
			Time:            event.Time,
			Title:           newTitle,
			Message:         newMessage,
			PreviousTitle:   currentTitle,
			PreviousMessage: currentMessage,
			Before:          &model.MessageSnapshot{Title: currentTitle, Message: currentMessage},
			After:           &model.MessageSnapshot{Title: newTitle, Message: newMessage},
			ActorUser:       req.ActorUser,
		}
		revisionQuery := `
			INSERT INTO message_revisions
				(revision_id, topic, message_id, sequence_id, version, kind, created_at,
				 previous_title, previous_message, title, message, actor_sender, actor_user)
			VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
		`
		if c.mu == nil {
			revisionQuery = `
			INSERT INTO message_revisions
				(revision_id, topic, message_id, sequence_id, version, kind, created_at,
				 previous_title, previous_message, title, message, actor_sender, actor_user)
			VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13)
		`
		}
		if _, err := tx.Exec(
			revisionQuery, rev.ID, req.Topic, target.ID, target.SequenceID, rev.Version, kind, event.Time,
			currentTitle, currentMessage, newTitle, newMessage, req.ActorSender, req.ActorUser,
		); err != nil {
			return nil, err
		}
		return &mutationOutcome{event: event, revision: rev}, nil
	})
	if err != nil {
		return nil, nil, err
	}
	return outcome.event, outcome.revision, nil
}

func (c *Cache) revisionByEventIDTx(tx *sql.Tx, revisionID string) (*model.MessageRevision, error) {
	query := `
		SELECT revision_id, topic, message_id, sequence_id, version, kind, created_at,
		       previous_title, previous_message, title, message, actor_user
		FROM message_revisions WHERE revision_id = ?
	`
	if c.mu == nil {
		query = `
		SELECT revision_id, topic, message_id, sequence_id, version, kind, created_at,
		       previous_title, previous_message, title, message, actor_user
		FROM message_revisions WHERE revision_id = $1
	`
	}
	var rev model.MessageRevision
	var actorUser string
	err := tx.QueryRow(query, revisionID).Scan(
		&rev.ID, &rev.Topic, &rev.MessageID, &rev.SequenceID, &rev.Version, &rev.Type, &rev.Time,
		&rev.PreviousTitle, &rev.PreviousMessage, &rev.Title, &rev.Message, &actorUser,
	)
	if err != nil {
		return nil, err
	}
	rev.ActorUser = actorUser
	rev.Before = &model.MessageSnapshot{Title: rev.PreviousTitle, Message: rev.PreviousMessage}
	rev.After = &model.MessageSnapshot{Title: rev.Title, Message: rev.Message}
	return &rev, nil
}

func (c *Cache) mutationSelectColumns() string {
	if c.mu == nil {
		return "mid, sequence_id, time, event, expires, topic, message, title, priority, tags, click, icon, actions, attachment_name, attachment_type, attachment_size, attachment_expires, attachment_url, sender, user_id, content_type, encoding, target_id, revision, invalid"
	}
	return "mid, sequence_id, time, event, expires, topic, message, title, priority, tags, click, icon, actions, attachment_name, attachment_type, attachment_size, attachment_expires, attachment_url, sender, user, content_type, encoding, target_id, revision, invalid"
}
