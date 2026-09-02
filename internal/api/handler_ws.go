package api

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"nhooyr.io/websocket"

	"github.com/openjobspec/ojs-backend-redis/internal/core"
)

const (
	wsPingInterval = 30 * time.Second
	wsPongTimeout  = 10 * time.Second
	wsWriteTimeout = 5 * time.Second

	// wsMaxSubscriptionsPerConnection bounds goroutines, fan-out buffers, and
	// backend subscription references owned by one WebSocket client.
	wsMaxSubscriptionsPerConnection = 64
)

// WSHandler handles WebSocket connections for real-time job updates.
type WSHandler struct {
	backend    core.Backend
	subscriber core.EventSubscriber
	eventID    atomic.Uint64
}

// NewWSHandler creates a new WSHandler.
func NewWSHandler(backend core.Backend, subscriber core.EventSubscriber) *WSHandler {
	return &WSHandler{
		backend:    backend,
		subscriber: subscriber,
	}
}

type wsMessage struct {
	Action  string `json:"action,omitempty"`
	Channel string `json:"channel,omitempty"`
}

type wsResponse struct {
	Type      string          `json:"type"`
	Channel   string          `json:"channel,omitempty"`
	Event     string          `json:"event,omitempty"`
	Data      json.RawMessage `json:"data,omitempty"`
	ID        string          `json:"id,omitempty"`
	Timestamp string          `json:"timestamp,omitempty"`
	Code      string          `json:"code,omitempty"`
	Message   string          `json:"message,omitempty"`
}

type wsSubscription struct {
	channel string
	cancel  func()
}

type wsConnection struct {
	mu      sync.Mutex
	writeMu sync.Mutex
	subs    map[string]*wsSubscription
}

func newWSConnection() *wsConnection {
	return &wsConnection{subs: make(map[string]*wsSubscription)}
}

func (c *wsConnection) close() {
	c.mu.Lock()
	subscriptions := make([]*wsSubscription, 0, len(c.subs))
	for channel, subscription := range c.subs {
		delete(c.subs, channel)
		subscriptions = append(subscriptions, subscription)
	}
	c.mu.Unlock()
	for _, subscription := range subscriptions {
		subscription.cancel()
	}
}

// Handle handles GET /ojs/v1/ws
func (h *WSHandler) Handle(w http.ResponseWriter, r *http.Request) {
	conn, err := websocket.Accept(w, r, &websocket.AcceptOptions{
		Subprotocols: []string{"ojs.v1"},
	})
	if err != nil {
		slog.Error("websocket accept failed", "error", err)
		return
	}
	defer conn.Close(websocket.StatusNormalClosure, "connection closed")

	ctx, cancel := context.WithCancel(r.Context())
	defer cancel()
	state := newWSConnection()
	defer state.close()

	// Start ping loop
	go h.pingLoop(ctx, conn)

	for {
		_, msgBytes, err := conn.Read(ctx)
		if err != nil {
			if websocket.CloseStatus(err) != -1 {
				slog.Debug("websocket closed", "status", websocket.CloseStatus(err))
			}
			return
		}

		var msg wsMessage
		if err := json.Unmarshal(msgBytes, &msg); err != nil {
			h.writeJSON(ctx, conn, state, wsResponse{
				Type:    "error",
				Code:    "invalid_request",
				Message: "Invalid JSON message.",
			})
			continue
		}

		switch msg.Action {
		case "subscribe":
			h.handleSubscribe(ctx, conn, state, msg.Channel)
		case "unsubscribe":
			h.handleUnsubscribe(ctx, conn, state, msg.Channel)
		default:
			h.writeJSON(ctx, conn, state, wsResponse{
				Type:    "error",
				Code:    "invalid_request",
				Message: "Unknown action. Use 'subscribe' or 'unsubscribe'.",
			})
		}
	}
}

func (h *WSHandler) handleSubscribe(
	ctx context.Context,
	conn *websocket.Conn,
	state *wsConnection,
	channel string,
) {
	if response := subscriptionAdmission(state, channel); response != nil {
		h.writeJSON(ctx, conn, state, *response)
		return
	}

	events, unsubscribe, failure := h.openSubscription(ctx, channel)
	if failure != nil {
		h.writeJSON(ctx, conn, state, *failure)
		return
	}

	subscription := &wsSubscription{
		channel: channel,
		cancel:  onceFunc(unsubscribe),
	}
	state.mu.Lock()
	if _, exists := state.subs[channel]; exists || len(state.subs) >= wsMaxSubscriptionsPerConnection {
		state.mu.Unlock()
		unsubscribe()
		return
	}
	state.subs[channel] = subscription
	state.mu.Unlock()

	h.writeJSON(ctx, conn, state, wsResponse{
		Type:    "subscribed",
		Channel: channel,
	})
	go h.forwardSubscription(ctx, conn, state, subscription, events)
}

func subscriptionAdmission(state *wsConnection, channel string) *wsResponse {
	state.mu.Lock()
	defer state.mu.Unlock()
	if _, exists := state.subs[channel]; exists {
		return &wsResponse{Type: "subscribed", Channel: channel}
	}
	if len(state.subs) >= wsMaxSubscriptionsPerConnection {
		return &wsResponse{
			Type: "error", Code: "resource_exhausted",
			Message: "WebSocket subscription limit reached.",
		}
	}
	return nil
}

func (h *WSHandler) openSubscription(
	ctx context.Context,
	channel string,
) (<-chan *core.JobEvent, func(), *wsResponse) {
	var (
		events      <-chan *core.JobEvent
		unsubscribe func()
		err         error
	)
	switch {
	case strings.HasPrefix(channel, "job:"):
		events, unsubscribe, err = h.openJobSubscription(ctx, strings.TrimPrefix(channel, "job:"))
	case strings.HasPrefix(channel, "queue:"):
		events, unsubscribe, err = h.openQueueSubscription(ctx, strings.TrimPrefix(channel, "queue:"))
	case channel == "all":
		events, unsubscribe, err = h.subscriber.SubscribeAll()
	default:
		return nil, nil, &wsResponse{
			Type: "error", Code: "invalid_request",
			Message: "Invalid channel. Use 'job:{id}', 'queue:{name}', or 'all'.",
		}
	}
	if err != nil {
		return nil, nil, subscriptionFailure(err)
	}
	return events, unsubscribe, nil
}

func subscriptionFailure(err error) *wsResponse {
	var ojsErr *core.OJSError
	if errors.As(err, &ojsErr) {
		switch ojsErr.Code {
		case core.ErrCodeNotFound:
			return &wsResponse{Type: "error", Code: "not_found", Message: ojsErr.Message}
		case core.ErrCodeInvalidRequest:
			return &wsResponse{Type: "error", Code: "invalid_request", Message: ojsErr.Message}
		}
	}
	return &wsResponse{Type: "error", Code: "internal_error", Message: "Failed to subscribe."}
}

func (h *WSHandler) openJobSubscription(
	ctx context.Context,
	jobID string,
) (<-chan *core.JobEvent, func(), error) {
	if jobID == "" {
		return nil, nil, core.NewInvalidRequestError("Job channel requires an ID.", nil)
	}
	if _, err := h.backend.Info(ctx, jobID); err != nil {
		return nil, nil, err
	}
	return h.subscriber.SubscribeJob(jobID)
}

func (h *WSHandler) openQueueSubscription(
	ctx context.Context,
	queue string,
) (<-chan *core.JobEvent, func(), error) {
	if queue == "" || !h.queueExists(ctx, queue) {
		return nil, nil, core.NewNotFoundError("Queue", queue)
	}
	return h.subscriber.SubscribeQueue(queue)
}

func (h *WSHandler) forwardSubscription(
	ctx context.Context,
	conn *websocket.Conn,
	state *wsConnection,
	subscription *wsSubscription,
	events <-chan *core.JobEvent,
) {
	defer func() {
		state.mu.Lock()
		if state.subs[subscription.channel] == subscription {
			delete(state.subs, subscription.channel)
		}
		state.mu.Unlock()
		subscription.cancel()
	}()
	for {
		select {
		case <-ctx.Done():
			return
		case event, ok := <-events:
			if !ok {
				return
			}
			data, err := json.Marshal(event)
			if err != nil {
				slog.Warn("failed to marshal WebSocket event", "error", err)
				continue
			}
			id := h.eventID.Add(1)
			h.writeJSON(ctx, conn, state, wsResponse{
				Type: "event", Channel: subscription.channel,
				Event: event.EventType, Data: data, ID: formatEventID(id), Timestamp: event.Timestamp,
			})
		}
	}
}

func onceFunc(fn func()) func() {
	if fn == nil {
		return func() {}
	}
	var once sync.Once
	return func() {
		once.Do(fn)
	}
}

func (h *WSHandler) handleUnsubscribe(
	ctx context.Context,
	conn *websocket.Conn,
	state *wsConnection,
	channel string,
) {
	state.mu.Lock()
	subscription := state.subs[channel]
	delete(state.subs, channel)
	state.mu.Unlock()
	if subscription != nil {
		subscription.cancel()
	}

	h.writeJSON(ctx, conn, state, wsResponse{
		Type:    "unsubscribed",
		Channel: channel,
	})
}

func (h *WSHandler) queueExists(ctx context.Context, queue string) bool {
	queues, err := h.backend.ListQueues(ctx)
	if err != nil {
		return false
	}
	for _, registered := range queues {
		if registered.Name == queue {
			return true
		}
	}
	return false
}

func (h *WSHandler) writeJSON(
	ctx context.Context,
	conn *websocket.Conn,
	state *wsConnection,
	msg wsResponse,
) {
	data, err := json.Marshal(msg)
	if err != nil {
		return
	}
	writeCtx, cancel := context.WithTimeout(ctx, wsWriteTimeout)
	defer cancel()
	state.writeMu.Lock()
	defer state.writeMu.Unlock()
	if err := conn.Write(writeCtx, websocket.MessageText, data); err != nil {
		slog.Debug("websocket write failed", "error", err)
	}
}

func (h *WSHandler) pingLoop(ctx context.Context, conn *websocket.Conn) {
	ticker := time.NewTicker(wsPingInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			pingCtx, cancel := context.WithTimeout(ctx, wsPongTimeout)
			err := conn.Ping(pingCtx)
			cancel()
			if err != nil {
				slog.Debug("websocket ping failed", "error", err)
				return
			}
		}
	}
}

func formatEventID(id uint64) string {
	return "evt_" + strconv.FormatUint(id, 10)
}
