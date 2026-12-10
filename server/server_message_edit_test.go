package server

import (
	"encoding/json"
	"net/http"
	"strings"
	"sync"
	"testing"

	"github.com/stretchr/testify/require"
	"heckel.io/ntfy/v2/model"
	"heckel.io/ntfy/v2/user"
	"heckel.io/ntfy/v2/util"
)

func TestServer_MessageEditHistoryAndRecall(t *testing.T) {
	forEachBackend(t, func(t *testing.T, databaseURL string) {
		t.Parallel()
		s := newTestServer(t, newTestConfig(t, databaseURL))

		published := request(t, s, http.MethodPut, "/mytopic", "original body", map[string]string{
			"Title": "Original title",
		})
		require.Equal(t, http.StatusOK, published.Code, published.Body.String())
		original := toMessage(t, published.Body.String())
		require.NotEmpty(t, original.ID)

		topics, err := s.topicsFromIDs(nil, "mytopic")
		require.NoError(t, err)
		topic := topics[0]
		var mu sync.Mutex
		liveEvents := make([]*model.Message, 0)
		subscriberID := topic.Subscribe(func(_ *visitor, m *model.Message) error {
			mu.Lock()
			defer mu.Unlock()
			liveEvents = append(liveEvents, m)
			return nil
		}, nil, func() {})
		t.Cleanup(func() { topic.Unsubscribe(subscriberID) })

		editResp := request(t, s, http.MethodPatch, "/mytopic/"+original.ID,
			`{"title":"Corrected title","message":"Corrected body"}`,
			map[string]string{"Content-Type": "application/json"})
		require.Equal(t, http.StatusOK, editResp.Code, editResp.Body.String())
		editEvent := toMessage(t, editResp.Body.String())
		require.Equal(t, model.MessageEditEvent, editEvent.Event)
		require.Equal(t, original.ID, editEvent.TargetID)
		require.Equal(t, 1, editEvent.Revision)
		require.Equal(t, "Corrected title", editEvent.Title)
		require.Equal(t, "Corrected body", editEvent.Message)

		waitFor(t, func() bool {
			mu.Lock()
			defer mu.Unlock()
			return len(liveEvents) == 1 && liveEvents[0].Event == model.MessageEditEvent
		})

		historyResp := request(t, s, http.MethodGet, "/mytopic/"+original.ID+"/history", "", nil)
		require.Equal(t, http.StatusOK, historyResp.Code, historyResp.Body.String())
		var history model.MessageEditHistory
		require.NoError(t, json.Unmarshal([]byte(historyResp.Body.String()), &history))
		require.Equal(t, "active", history.Status)
		require.Len(t, history.Revisions, 1)
		firstRevision := history.Revisions[0]
		require.Equal(t, 1, firstRevision.Version)
		require.Equal(t, model.MessageEditEvent, firstRevision.Type)
		require.Equal(t, "Original title", firstRevision.PreviousTitle)
		require.Equal(t, "original body", firstRevision.PreviousMessage)
		require.Equal(t, "Corrected title", firstRevision.Title)
		require.Equal(t, "Corrected body", firstRevision.Message)
		require.Equal(t, "Original title", firstRevision.Before.Title)
		require.Equal(t, "original body", firstRevision.Before.Message)
		require.Equal(t, "Corrected title", firstRevision.After.Title)
		require.Equal(t, "Corrected body", firstRevision.After.Message)

		pollResp := request(t, s, http.MethodGet, "/mytopic/json?poll=1", "", nil)
		require.Equal(t, http.StatusOK, pollResp.Code, pollResp.Body.String())
		pollLines := strings.Split(strings.TrimSpace(pollResp.Body.String()), "\n")
		require.Len(t, pollLines, 1)
		polledEdit := toMessage(t, pollLines[0])
		require.Equal(t, model.MessageEditEvent, polledEdit.Event)
		require.Equal(t, "Corrected body", polledEdit.Message)
		require.NotContains(t, pollResp.Body.String(), "original body")
		require.NotContains(t, pollResp.Body.String(), "Original title")

		secondEdit := request(t, s, http.MethodPost, "/mytopic/"+original.ID+"/edit",
			"Second corrected body", map[string]string{"X-Title": "Second title"})
		require.Equal(t, http.StatusOK, secondEdit.Code, secondEdit.Body.String())
		secondEvent := toMessage(t, secondEdit.Body.String())
		require.Equal(t, 2, secondEvent.Revision)
		require.Equal(t, "Second title", secondEvent.Title)
		require.Equal(t, "Second corrected body", secondEvent.Message)

		historyResp = request(t, s, http.MethodGet, "/mytopic/"+original.ID+"/history", "", nil)
		require.Equal(t, http.StatusOK, historyResp.Code)
		require.NoError(t, json.Unmarshal([]byte(historyResp.Body.String()), &history))
		require.Len(t, history.Revisions, 2)
		require.Equal(t, "Corrected title", history.Revisions[1].PreviousTitle)
		require.Equal(t, "Corrected body", history.Revisions[1].PreviousMessage)
		require.Equal(t, "Second title", history.Revisions[1].Title)
		require.Equal(t, "Second corrected body", history.Revisions[1].Message)

		pollResp = request(t, s, http.MethodGet, "/mytopic/json?poll=1", "", nil)
		require.Equal(t, http.StatusOK, pollResp.Code)
		pollLines = strings.Split(strings.TrimSpace(pollResp.Body.String()), "\n")
		require.Len(t, pollLines, 1)
		require.Equal(t, "Second corrected body", toMessage(t, pollLines[0]).Message)
		body := pollResp.Body.String()
		require.NotContains(t, body, "original body")
		require.NotContains(t, body, "Corrected body")

		recallResp := request(t, s, http.MethodDelete, "/mytopic/"+original.ID+"/recall", "", nil)
		require.Equal(t, http.StatusOK, recallResp.Code, recallResp.Body.String())
		recallEvent := toMessage(t, recallResp.Body.String())
		require.Equal(t, model.MessageRecallEvent, recallEvent.Event)
		require.Equal(t, original.ID, recallEvent.TargetID)
		require.Equal(t, 3, recallEvent.Revision)
		require.Empty(t, recallEvent.Message)

		waitFor(t, func() bool {
			mu.Lock()
			defer mu.Unlock()
			return len(liveEvents) == 3 && liveEvents[2].Event == model.MessageRecallEvent
		})

		historyResp = request(t, s, http.MethodGet, "/mytopic/"+original.ID+"/history", "", nil)
		require.Equal(t, http.StatusOK, historyResp.Code)
		require.NoError(t, json.Unmarshal([]byte(historyResp.Body.String()), &history))
		require.Equal(t, "recalled", history.Status)
		require.Len(t, history.Revisions, 3)
		recallRevision := history.Revisions[2]
		require.Equal(t, model.MessageRecallEvent, recallRevision.Type)
		require.Equal(t, "Second title", recallRevision.PreviousTitle)
		require.Equal(t, "Second corrected body", recallRevision.PreviousMessage)
		require.Empty(t, recallRevision.Title)
		require.Empty(t, recallRevision.Message)

		pollResp = request(t, s, http.MethodGet, "/mytopic/json?poll=1", "", nil)
		require.Equal(t, http.StatusOK, pollResp.Code)
		pollLines = strings.Split(strings.TrimSpace(pollResp.Body.String()), "\n")
		require.Len(t, pollLines, 1)
		polledRecall := toMessage(t, pollLines[0])
		require.Equal(t, model.MessageRecallEvent, polledRecall.Event)
		require.Equal(t, original.ID, polledRecall.TargetID)
		require.Empty(t, polledRecall.Message)
		recalledBody := pollResp.Body.String()
		require.NotContains(t, recalledBody, "original body")
		require.NotContains(t, recalledBody, "Corrected body")
		require.NotContains(t, recalledBody, "Second corrected body")
		require.NotContains(t, recalledBody, "Original title")
		require.NotContains(t, recalledBody, "Corrected title")
		require.NotContains(t, recalledBody, "Second title")

		editAfterRecall := request(t, s, http.MethodPatch, "/mytopic/"+original.ID,
			`{"title":"resurrected","message":"should fail"}`,
			map[string]string{"Content-Type": "application/json"})
		require.Equal(t, http.StatusConflict, editAfterRecall.Code)

		repeatRecall := request(t, s, http.MethodPost, "/mytopic/"+original.ID+"/withdraw", "", nil)
		require.Equal(t, http.StatusOK, repeatRecall.Code, repeatRecall.Body.String())
		repeatRecallEvent := toMessage(t, repeatRecall.Body.String())
		require.Equal(t, recallEvent.ID, repeatRecallEvent.ID)

		pollResp = request(t, s, http.MethodGet, "/mytopic/json?poll=1", "", nil)
		require.Equal(t, http.StatusOK, pollResp.Code)
		pollLines = strings.Split(strings.TrimSpace(pollResp.Body.String()), "\n")
		require.Len(t, pollLines, 1)
		require.Equal(t, model.MessageRecallEvent, toMessage(t, pollLines[0]).Event)

		historyResp = request(t, s, http.MethodGet, "/mytopic/"+original.ID+"/history", "", nil)
		require.Equal(t, http.StatusOK, historyResp.Code)
		require.NoError(t, json.Unmarshal([]byte(historyResp.Body.String()), &history))
		require.Len(t, history.Revisions, 3)
	})
}

func TestServer_MessageEdit_InvalidRequestsAndMissingMessage(t *testing.T) {
	s := newTestServer(t, newTestConfig(t, ""))

	resp := request(t, s, http.MethodPatch, "/mytopic/does-not-exist",
		`{"message":"x"}`, map[string]string{"Content-Type": "application/json"})
	require.Equal(t, http.StatusNotFound, resp.Code)

	published := request(t, s, http.MethodPut, "/mytopic", "valid body", nil)
	require.Equal(t, http.StatusOK, published.Code)
	original := toMessage(t, published.Body.String())

	emptyEdit := request(t, s, http.MethodPatch, "/mytopic/"+original.ID,
		`{"message":"   "}`, map[string]string{"Content-Type": "application/json"})
	require.Equal(t, http.StatusBadRequest, emptyEdit.Code)

	noFields := request(t, s, http.MethodPatch, "/mytopic/"+original.ID,
		`{}`, map[string]string{"Content-Type": "application/json"})
	require.Equal(t, http.StatusBadRequest, noFields.Code)

	badJSON := request(t, s, http.MethodPatch, "/mytopic/"+original.ID,
		`{not-json`, map[string]string{"Content-Type": "application/json"})
	require.Equal(t, http.StatusBadRequest, badJSON.Code)

	unknownHistory := request(t, s, http.MethodGet, "/mytopic/missing-id/history", "", nil)
	require.Equal(t, http.StatusNotFound, unknownHistory.Code)
}

func TestServer_MessageEdit_PublisherAuthorization(t *testing.T) {
	conf := newTestConfigWithAuthFile(t, "")
	s := newTestServer(t, conf)
	require.NoError(t, s.userManager.AddUser("alice", "alice-password", user.RoleUser, false))
	require.NoError(t, s.userManager.AddUser("bob", "bob-password", user.RoleUser, false))

	aliceAuth := map[string]string{"Authorization": util.BasicAuth("alice", "alice-password")}
	bobAuth := map[string]string{"Authorization": util.BasicAuth("bob", "bob-password")}

	published := request(t, s, http.MethodPut, "/private-topic", "alice original", aliceAuth)
	require.Equal(t, http.StatusOK, published.Code, published.Body.String())
	original := toMessage(t, published.Body.String())

	bobEdit := request(t, s, http.MethodPatch, "/private-topic/"+original.ID,
		`{"message":"bob cannot edit"}`,
		map[string]string{"Content-Type": "application/json", "Authorization": bobAuth["Authorization"]})
	require.Equal(t, http.StatusForbidden, bobEdit.Code)
	require.Equal(t, 40303, toHTTPError(t, bobEdit.Body.String()).Code)

	bobRecall := request(t, s, http.MethodDelete, "/private-topic/"+original.ID+"/recall", "", bobAuth)
	require.Equal(t, http.StatusForbidden, bobRecall.Code)

	aliceEdit := request(t, s, http.MethodPatch, "/private-topic/"+original.ID,
		`{"title":"Alice corrected","message":"alice corrected"}`,
		map[string]string{"Content-Type": "application/json", "Authorization": aliceAuth["Authorization"]})
	require.Equal(t, http.StatusOK, aliceEdit.Code, aliceEdit.Body.String())

	aliceRecall := request(t, s, http.MethodDelete, "/private-topic/"+original.ID+"/recall", "", aliceAuth)
	require.Equal(t, http.StatusOK, aliceRecall.Code, aliceRecall.Body.String())

	history := request(t, s, http.MethodGet, "/private-topic/"+original.ID+"/history", "", aliceAuth)
	require.Equal(t, http.StatusOK, history.Code)
	var recorded model.MessageEditHistory
	require.NoError(t, json.Unmarshal([]byte(history.Body.String()), &recorded))
	require.Equal(t, "recalled", recorded.Status)
	require.Len(t, recorded.Revisions, 2)

	bobHistory := request(t, s, http.MethodGet, "/private-topic/"+original.ID+"/history", "", bobAuth)
	require.Equal(t, http.StatusForbidden, bobHistory.Code)
	require.Equal(t, 40303, toHTTPError(t, bobHistory.Body.String()).Code)
}

func TestServer_MessageRecall_DeleteMessageIDAlias(t *testing.T) {
	s := newTestServer(t, newTestConfig(t, ""))
	published := request(t, s, http.MethodPut, "/alias-topic", "alias original", map[string]string{"Title": "Alias title"})
	require.Equal(t, http.StatusOK, published.Code, published.Body.String())
	original := toMessage(t, published.Body.String())

	resp := request(t, s, http.MethodDelete, "/alias-topic/"+original.ID, "", nil)
	require.Equal(t, http.StatusOK, resp.Code, resp.Body.String())
	recall := toMessage(t, resp.Body.String())
	require.Equal(t, model.MessageRecallEvent, recall.Event)
	require.Equal(t, original.ID, recall.TargetID)

	poll := request(t, s, http.MethodGet, "/alias-topic/json?poll=1", "", nil)
	require.Equal(t, http.StatusOK, poll.Code)
	lines := strings.Split(strings.TrimSpace(poll.Body.String()), "\n")
	require.Len(t, lines, 1)
	require.Equal(t, model.MessageRecallEvent, toMessage(t, lines[0]).Event)
	require.NotContains(t, poll.Body.String(), "alias original")
	require.NotContains(t, poll.Body.String(), "Alias title")
}
