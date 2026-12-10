package server

import (
	"errors"
	"net/http"
	"strings"
	"unicode/utf8"

	"heckel.io/ntfy/v2/message"
	"heckel.io/ntfy/v2/model"
	"heckel.io/ntfy/v2/util"
)

type messageEditRequestBody struct {
	Title   *string `json:"title"`
	Message *string `json:"message"`
}

// handleMessageEdit updates the title and/or body of an already sent message. The store writes a
// new revision and a message_edit event in one transaction; the event is then fanned out exactly
// like a normal publish.
func (s *Server) handleMessageEdit(w http.ResponseWriter, r *http.Request, v *visitor) error {
	if s.readOnly.Load() {
		return errHTTPServiceUnavailableDraining
	}
	t, err := fromContext[*topic](r, contextTopic)
	if err != nil {
		return err
	}
	if err := s.checkMessageMutationRate(w, r, v, t); err != nil {
		return err
	}
	targetID, errHTTP := s.sequenceIDFromPath(r.URL.Path)
	if errHTTP != nil {
		return errHTTP.With(t)
	}
	req, err := parseMessageEditRequest(r, s.config.MessageSizeLimit)
	if err != nil {
		return err
	}
	if title := readParam(r, "x-title", "title"); title != "" {
		req.Title = &title
	}
	if body := readParam(r, "x-message", "message", "m"); body != "" {
		req.Message = &body
	}
	if req.Title == nil && req.Message == nil {
		return errHTTPBadRequestMessageEditInvalid.With(t).Wrap("at least one of title or message must be provided")
	}
	if req.Title != nil && len(*req.Title) > messageTitleSizeLimit {
		return errHTTPBadRequestTitleTooLarge.With(t)
	}
	if req.Message != nil {
		if len(*req.Message) > s.config.MessageSizeLimit {
			return errHTTPBadRequestMessageEditInvalid.With(t).Wrap("message exceeds the %d byte limit", s.config.MessageSizeLimit)
		}
		if strings.TrimSpace(*req.Message) == "" {
			return errHTTPBadRequestMessageEditInvalid.With(t).Wrap("message must not be empty")
		}
	}

	target, err := s.messageCache.MessageInTopic(t.ID, targetID)
	if errors.Is(err, model.ErrMessageNotFound) {
		return errHTTPNotFoundMessage.With(t)
	} else if err != nil {
		return err
	}
	if errHTTP := s.authorizeMessagePublisher(v, target); errHTTP != nil {
		return errHTTP.With(t)
	}

	m, _, err := s.messageCache.EditMessage(message.MessageMutationRequest{
		Topic:       t.ID,
		MessageID:   targetID,
		ActorSender: v.IP().String(),
		ActorUser:   v.MaybeUserID(),
		Title:       req.Title,
		Message:     req.Message,
	})
	if err != nil {
		return mapMessageMutationError(err, t)
	}
	return s.publishMessageMutation(w, r, v, t, m)
}

// handleMessageRecall withdraws a sent message. Subscribers receive message_recall and remove
// the target; replay queries hide all superseded content.
func (s *Server) handleMessageRecall(w http.ResponseWriter, r *http.Request, v *visitor) error {
	if s.readOnly.Load() {
		return errHTTPServiceUnavailableDraining
	}
	t, err := fromContext[*topic](r, contextTopic)
	if err != nil {
		return err
	}
	if err := s.checkMessageMutationRate(w, r, v, t); err != nil {
		return err
	}
	targetID, errHTTP := s.sequenceIDFromPath(r.URL.Path)
	if errHTTP != nil {
		return errHTTP.With(t)
	}
	target, err := s.messageCache.MessageInTopic(t.ID, targetID)
	if errors.Is(err, model.ErrMessageNotFound) {
		return errHTTPNotFoundMessage.With(t)
	} else if err != nil {
		return err
	}
	if errHTTP := s.authorizeMessagePublisher(v, target); errHTTP != nil {
		return errHTTP.With(t)
	}

	m, _, err := s.messageCache.RecallMessage(message.MessageMutationRequest{
		Topic:       t.ID,
		MessageID:   targetID,
		ActorSender: v.IP().String(),
		ActorUser:   v.MaybeUserID(),
	})
	if err != nil {
		return mapMessageMutationError(err, t)
	}
	return s.publishMessageMutation(w, r, v, t, m)
}

// handleMessageHistory returns the retained before/after revisions for one message. Only the
// original publisher (or an admin) may read the audit trail, so a recall cannot be bypassed by
// asking the revision endpoint for old content.
func (s *Server) handleMessageHistory(w http.ResponseWriter, r *http.Request, v *visitor) error {
	t, err := fromContext[*topic](r, contextTopic)
	if err != nil {
		return err
	}
	targetID, errHTTP := s.sequenceIDFromPath(r.URL.Path)
	if errHTTP != nil {
		return errHTTP.With(t)
	}
	target, err := s.messageCache.MessageInTopic(t.ID, targetID)
	if errors.Is(err, model.ErrMessageNotFound) {
		return errHTTPNotFoundMessage.With(t)
	} else if err != nil {
		return err
	}
	if errHTTP := s.authorizeMessagePublisher(v, target); errHTTP != nil {
		return errHTTP.With(t)
	}
	history, err := s.messageCache.MessageHistory(t.ID, targetID)
	if errors.Is(err, model.ErrMessageNotFound) {
		return errHTTPNotFoundMessage.With(t)
	} else if err != nil {
		return err
	}
	return s.writeJSON(w, history)
}

func (s *Server) checkMessageMutationRate(w http.ResponseWriter, r *http.Request, v *visitor, t *topic) *errHTTP {
	vrate, err := fromContext[*visitor](r, contextRateVisitor)
	if err != nil {
		return errHTTPInternalError.Wrap("%s", err.Error())
	}
	if util.ContainsIP(s.config.VisitorRequestExemptPrefixes, v.ip) {
		return nil
	}
	d := vrate.MessageAllowed()
	if !d.OK {
		setRateLimitHeaders(w, d)
		return errHTTPTooManyRequestsLimitMessages.With(t).WithLimitDecision(d)
	}
	setRateLimitHeaders(w, d)
	return nil
}

func (s *Server) authorizeMessagePublisher(v *visitor, m *model.Message) *errHTTP {
	if v.User() != nil && v.User().IsAdmin() {
		return nil
	}
	if m.User != "" {
		if v.MaybeUserID() == m.User {
			return nil
		}
		return errHTTPForbiddenMessagePublisher
	}
	if v.User() != nil {
		// An anonymous publication is tied to its network identity; an authenticated account
		// did not publish it and the topic write ACL alone does not establish ownership.
		return errHTTPForbiddenMessagePublisher
	}
	if m.Sender.IsValid() && v.IP().IsValid() && m.Sender == v.IP() {
		return nil
	}
	// Identity information is unavailable (for example a legacy row or a proxy configuration
	// without a usable client address). The route already passed the topic write authorization.
	return nil
}

func (s *Server) publishMessageMutation(w http.ResponseWriter, r *http.Request, v *visitor, t *topic, m *model.Message) error {
	if err := s.dispatch(v, t, m, dispatchOpts{firebase: true, webPush: true}); err != nil {
		return err
	}
	s.mu.Lock()
	s.messages++
	s.mu.Unlock()
	logvrm(v, r, m).Tag(tagPublish).Debug("Published %s for message %s", m.Event, m.TargetID)
	return s.writeJSON(w, m.ForJSON())
}

func mapMessageMutationError(err error, t *topic) error {
	switch {
	case errors.Is(err, model.ErrMessageNotFound):
		return errHTTPNotFoundMessage.With(t)
	case errors.Is(err, message.ErrMessageRecalled):
		return errHTTPConflictMessageRecalled.With(t)
	default:
		return errHTTPBadRequestMessageEditInvalid.With(t).Wrap("%s", err.Error())
	}
}

func parseMessageEditRequest(r *http.Request, maxBody int) (*messageEditRequestBody, error) {
	contentType := strings.ToLower(r.Header.Get("Content-Type"))
	if r.Method == http.MethodPatch || strings.Contains(contentType, "application/json") {
		return readJSONWithLimit[messageEditRequestBody](r.Body, maxBody*2, false)
	}
	body, err := util.Peek(r.Body, maxBody)
	if err != nil {
		return nil, err
	}
	defer body.Close()
	if body.LimitReached {
		return nil, errHTTPEntityTooLargeJSONBody
	}
	if !utf8.Valid(body.PeekedBytes) {
		return nil, errHTTPBadRequestMessageNotUTF8
	}
	req := &messageEditRequestBody{}
	if text := strings.TrimSpace(string(body.PeekedBytes)); text != "" {
		req.Message = &text
	}
	return req, nil
}
