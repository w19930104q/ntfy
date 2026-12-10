package user

import (
	"fmt"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"golang.org/x/crypto/bcrypt"
)

func newTopicAccessTestManager(t *testing.T, filename string) *Manager {
	t.Helper()
	manager, err := newTestSQLiteManager(filename, "pragma journal_mode = WAL; pragma synchronous = normal;", &Config{
		DefaultAccess:       PermissionDenyAll,
		BcryptCost:          bcrypt.MinCost,
		QueueWriterInterval: DefaultUserStatsQueueWriterInterval,
	})
	require.NoError(t, err)
	t.Cleanup(func() { _ = manager.Close() })
	return manager
}

func TestManager_TopicGrants(t *testing.T) {
	filename := filepath.Join(t.TempDir(), "user.db")
	manager := newTopicAccessTestManager(t, filename)

	require.NoError(t, manager.AddUser("ben", "password", RoleUser, false))
	require.NoError(t, manager.AddUser("emma", "password", RoleUser, false))
	require.NoError(t, manager.AddUser("phil", "password", RoleAdmin, false))
	require.NoError(t, manager.AllowAccess("ben", "gold_topic", PermissionReadWrite))
	require.NoError(t, manager.AllowAccess("emma", "gold_topic", PermissionRead))
	require.NoError(t, manager.AllowAccess("phil", "gold_topic", PermissionRead))
	require.NoError(t, manager.AllowAccess(Everyone, "gold*", PermissionRead))

	grants, err := manager.TopicGrants("gold_topic")
	require.NoError(t, err)
	require.Equal(t, []TopicGrant{
		{Username: "ben", Grant: Grant{TopicPattern: "gold_topic", Permission: PermissionReadWrite}},
		{Username: "emma", Grant: Grant{TopicPattern: "gold_topic", Permission: PermissionRead}},
		{Username: "phil", Grant: Grant{TopicPattern: "gold_topic", Permission: PermissionRead}},
	}, grants)

	patternGrants, err := manager.TopicGrants("gold*")
	require.NoError(t, err)
	require.Equal(t, []TopicGrant{{
		Username: Everyone,
		Grant:    Grant{TopicPattern: "gold*", Permission: PermissionRead},
	}}, patternGrants)

	// Underscores are escaped in the stored key and unescaped in the API result.
	require.NoError(t, manager.AllowAccess("ben", "my_topic", PermissionWrite))
	underscoreGrants, err := manager.TopicGrants("my_topic")
	require.NoError(t, err)
	require.Equal(t, []TopicGrant{{
		Username: "ben",
		Grant:    Grant{TopicPattern: "my_topic", Permission: PermissionWrite},
	}}, underscoreGrants)

	_, err = manager.TopicGrants("bad/topic")
	require.ErrorIs(t, err, ErrInvalidArgument)

	// The rows are durable in the SQLite file and visible after reopening the manager.
	require.NoError(t, manager.Close())
	reopened := newTopicAccessTestManager(t, filename)
	reopenedGrants, err := reopened.TopicGrants("gold_topic")
	require.NoError(t, err)
	require.Len(t, reopenedGrants, 3)
}

func TestManager_TopicGrants_10000RowsWithin500Milliseconds(t *testing.T) {
	manager := newTopicAccessTestManager(t, filepath.Join(t.TempDir(), "user.db"))
	const count = 10_000

	tx, err := manager.db.Begin()
	require.NoError(t, err)
	userStmt, err := tx.Prepare(`
		INSERT INTO user (id, user, pass, role, sync_topic, provisioned, created)
		VALUES (?, ?, ?, 'user', '', 0, ?)
	`)
	require.NoError(t, err)
	accessStmt, err := tx.Prepare(`
		INSERT INTO user_access (user_id, topic, read, write, owner_user_id, provisioned)
		VALUES (?, 'performance-topic', 1, 0, NULL, 0)
	`)
	require.NoError(t, err)
	now := time.Now().Unix()
	for i := 0; i < count; i++ {
		userID := fmt.Sprintf("u_perf_%05d", i)
		username := fmt.Sprintf("perf%05d", i)
		_, err = userStmt.Exec(userID, username, "not-a-real-password", now)
		require.NoError(t, err)
		_, err = accessStmt.Exec(userID)
		require.NoError(t, err)
	}
	require.NoError(t, userStmt.Close())
	require.NoError(t, accessStmt.Close())
	require.NoError(t, tx.Commit())

	started := time.Now()
	grants, err := manager.TopicGrants("performance-topic")
	elapsed := time.Since(started)
	require.NoError(t, err)
	require.Len(t, grants, count)
	require.Less(t, elapsed, 500*time.Millisecond, "topic grant query took %s for %d grants", elapsed, count)
	t.Logf("TopicGrants returned %d grants in %s", count, elapsed.Round(time.Millisecond))
}
