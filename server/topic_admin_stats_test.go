package server

import (
	"encoding/json"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"heckel.io/ntfy/v2/user"
	"heckel.io/ntfy/v2/util"
)

func TestTopicStats_AdminAPI(t *testing.T) {
	s := newTestServer(t, newTestConfigWithAuthFile(t, ""))
	require.NoError(t, s.userManager.AddUser("phil", "phil", user.RoleAdmin, false))
	require.NoError(t, s.userManager.AddUser("ben", "ben", user.RoleUser, false))
	adminAuth := map[string]string{"Authorization": util.BasicAuth("phil", "phil")}

	releasePoll := make(chan struct{})
	var releaseOnce sync.Once
	testHookBeforeMessageCacheQuery = func() { <-releasePoll }
	defer func() {
		releaseOnce.Do(func() { close(releasePoll) })
		testHookBeforeMessageCacheQuery = nil
	}()
	pollDone := make(chan struct{})
	go func() {
		defer close(pollDone)
		request(t, s, "GET", "/mytopic/json?poll=1&since=all", "", nil)
	}()
	var myTopic *topic
	require.Eventually(t, func() bool {
		s.mu.RLock()
		myTopic = s.topics["mytopic"]
		s.mu.RUnlock()
		return myTopic != nil && myTopic.SubscribersCount() == 1
	}, time.Second, 10*time.Millisecond)

	rr := request(t, s, "PUT", "/other", "hello", nil)
	require.Equal(t, 200, rr.Code)

	rr = request(t, s, "GET", "/v1/topics", "", adminAuth)
	require.Equal(t, 200, rr.Code)

	var stats []*apiTopicStatsResponse
	require.NoError(t, json.NewDecoder(rr.Body).Decode(&stats))
	statsByTopic := make(map[string]*apiTopicStatsResponse, len(stats))
	for _, stat := range stats {
		statsByTopic[stat.Topic] = stat
	}
	require.Contains(t, statsByTopic, "mytopic")
	require.Equal(t, int64(1), statsByTopic["mytopic"].Subscribers)
	require.Contains(t, statsByTopic, "other")
	require.Equal(t, int64(1), statsByTopic["other"].Messages24h)
	require.Greater(t, statsByTopic["other"].TrafficBytes24h, int64(len("hello")))

	rr = request(t, s, "GET", "/v1/topics?topic=mytopic", "", adminAuth)
	require.Equal(t, 200, rr.Code)
	require.NoError(t, json.NewDecoder(rr.Body).Decode(&stats))
	require.Len(t, stats, 1)
	require.Equal(t, "mytopic", stats[0].Topic)

	rr = request(t, s, "GET", "/v1/topics?pattern=my*", "", adminAuth)
	require.Equal(t, 200, rr.Code)
	require.NoError(t, json.NewDecoder(rr.Body).Decode(&stats))
	require.Len(t, stats, 1)
	require.Equal(t, "mytopic", stats[0].Topic)

	rr = request(t, s, "GET", "/v1/topics", "", map[string]string{
		"Authorization": util.BasicAuth("ben", "ben"),
	})
	require.Equal(t, 401, rr.Code)

	rr = request(t, s, "GET", "/v1/topics", "", nil)
	require.Equal(t, 401, rr.Code)
	releaseOnce.Do(func() { close(releasePoll) })
	<-pollDone
}

func TestTopicStats_AdminAPIRejectsInvalidTopic(t *testing.T) {
	s := newTestServer(t, newTestConfigWithAuthFile(t, ""))
	require.NoError(t, s.userManager.AddUser("phil", "phil", user.RoleAdmin, false))

	rr := request(t, s, "GET", "/v1/topics?topic=bad/topic", "", map[string]string{
		"Authorization": util.BasicAuth("phil", "phil"),
	})
	require.Equal(t, 400, rr.Code)
}

func TestTopicStats_AdminAPIWithNopCache(t *testing.T) {
	conf := newTestConfigWithAuthFile(t, "")
	conf.CacheDuration = 0
	s := newTestServer(t, conf)
	require.NoError(t, s.userManager.AddUser("phil", "phil", user.RoleAdmin, false))

	rr := request(t, s, "PUT", "/nocache", "hello", nil)
	require.Equal(t, 200, rr.Code)

	rr = request(t, s, "GET", "/v1/topics?topic=nocache", "", map[string]string{
		"Authorization": util.BasicAuth("phil", "phil"),
	})
	require.Equal(t, 200, rr.Code)
	var stats []*apiTopicStatsResponse
	require.NoError(t, json.NewDecoder(rr.Body).Decode(&stats))
	require.Len(t, stats, 1)
	require.Equal(t, int64(1), stats[0].Messages24h)
	require.Greater(t, stats[0].TrafficBytes24h, int64(0))
}
