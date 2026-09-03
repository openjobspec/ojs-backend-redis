package redis

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"sync"

	goredis "github.com/redis/go-redis/v9"

	"github.com/openjobspec/ojs-backend-redis/internal/core"
)

const (
	eventChannelPrefix      = "ojs:events:"
	eventQueueChannelPrefix = "ojs:events:queue:"
	eventAllChannel         = "ojs:events:all"
)

func eventJobChannel(jobID string) string   { return eventChannelPrefix + jobID }
func eventQueueChannel(queue string) string { return eventQueueChannelPrefix + queue }

type sharedPubSub struct {
	pubsub    *goredis.PubSub
	listeners map[uint64]chan *core.JobEvent
}

// PubSubBroker multiplexes subscribers to the same logical channel onto one
// Redis Pub/Sub connection and reference-counts that connection.
type PubSubBroker struct {
	client *goredis.Client
	ctx    context.Context
	cancel context.CancelFunc

	mu            sync.Mutex
	subscriptions map[string]*sharedPubSub
	nextListener  uint64
	closed        bool
	wg            sync.WaitGroup
}

func NewPubSubBroker(client *goredis.Client) *PubSubBroker {
	ctx, cancel := context.WithCancel(context.Background())
	return &PubSubBroker{
		client:        client,
		ctx:           ctx,
		cancel:        cancel,
		subscriptions: make(map[string]*sharedPubSub),
	}
}

func (b *PubSubBroker) PublishJobEvent(event *core.JobEvent) error {
	data, err := json.Marshal(event)
	if err != nil {
		return fmt.Errorf("marshal event: %w", err)
	}

	pipe := b.client.Pipeline()
	message := string(data)
	pipe.Publish(b.ctx, eventJobChannel(event.JobID), message)
	if event.Queue != "" {
		pipe.Publish(b.ctx, eventQueueChannel(event.Queue), message)
	}
	pipe.Publish(b.ctx, eventAllChannel, message)
	if _, err := pipe.Exec(b.ctx); err != nil {
		return fmt.Errorf("publish event: %w", err)
	}
	return nil
}

func (b *PubSubBroker) SubscribeJob(jobID string) (<-chan *core.JobEvent, func(), error) {
	return b.subscribe(eventJobChannel(jobID))
}

func (b *PubSubBroker) SubscribeQueue(queue string) (<-chan *core.JobEvent, func(), error) {
	return b.subscribe(eventQueueChannel(queue))
}

func (b *PubSubBroker) SubscribeAll() (<-chan *core.JobEvent, func(), error) {
	return b.subscribe(eventAllChannel)
}

func (b *PubSubBroker) subscribe(channel string) (<-chan *core.JobEvent, func(), error) {
	b.mu.Lock()
	if b.closed {
		b.mu.Unlock()
		return nil, nil, fmt.Errorf("pubsub broker is closed")
	}
	if existing := b.subscriptions[channel]; existing != nil {
		listener, id := b.addListenerLocked(existing)
		b.mu.Unlock()
		return listener, b.unsubscribeFunc(channel, existing, id), nil
	}
	b.mu.Unlock()

	pubsub := b.client.Subscribe(b.ctx, channel)
	if _, err := pubsub.Receive(b.ctx); err != nil {
		_ = pubsub.Close()
		return nil, nil, fmt.Errorf("subscribe to %s: %w", channel, err)
	}
	candidate := &sharedPubSub{
		pubsub:    pubsub,
		listeners: make(map[uint64]chan *core.JobEvent),
	}

	b.mu.Lock()
	if b.closed {
		b.mu.Unlock()
		_ = pubsub.Close()
		return nil, nil, fmt.Errorf("pubsub broker is closed")
	}
	if existing := b.subscriptions[channel]; existing != nil {
		listener, id := b.addListenerLocked(existing)
		b.mu.Unlock()
		_ = pubsub.Close()
		return listener, b.unsubscribeFunc(channel, existing, id), nil
	}
	b.subscriptions[channel] = candidate
	listener, id := b.addListenerLocked(candidate)
	b.wg.Add(1)
	b.mu.Unlock()

	go b.runSubscription(channel, candidate)
	return listener, b.unsubscribeFunc(channel, candidate, id), nil
}

func (b *PubSubBroker) addListenerLocked(subscription *sharedPubSub) (chan *core.JobEvent, uint64) {
	b.nextListener++
	id := b.nextListener
	listener := make(chan *core.JobEvent, 64)
	subscription.listeners[id] = listener
	return listener, id
}

func (b *PubSubBroker) unsubscribeFunc(
	channel string,
	subscription *sharedPubSub,
	id uint64,
) func() {
	var once sync.Once
	return func() {
		once.Do(func() {
			var closePubSub bool
			b.mu.Lock()
			if current := b.subscriptions[channel]; current == subscription {
				if listener, ok := subscription.listeners[id]; ok {
					delete(subscription.listeners, id)
					close(listener)
				}
				if len(subscription.listeners) == 0 {
					delete(b.subscriptions, channel)
					closePubSub = true
				}
			}
			b.mu.Unlock()
			if closePubSub {
				_ = subscription.pubsub.Close()
			}
		})
	}
}

func (b *PubSubBroker) runSubscription(channel string, subscription *sharedPubSub) {
	defer b.wg.Done()
	redisMessages := subscription.pubsub.Channel()
	for {
		select {
		case <-b.ctx.Done():
			return
		case message, ok := <-redisMessages:
			if !ok {
				b.closeSharedSubscription(channel, subscription)
				return
			}
			var event core.JobEvent
			if err := json.Unmarshal([]byte(message.Payload), &event); err != nil {
				slog.Warn("failed to unmarshal pubsub event", "channel", channel, "error", err)
				continue
			}
			b.mu.Lock()
			if b.subscriptions[channel] == subscription {
				for _, listener := range subscription.listeners {
					select {
					case listener <- &event:
					default:
						slog.Warn("dropping event, subscriber channel full", "channel", channel)
					}
				}
			}
			b.mu.Unlock()
		}
	}
}

func (b *PubSubBroker) closeSharedSubscription(channel string, subscription *sharedPubSub) {
	b.mu.Lock()
	if b.subscriptions[channel] == subscription {
		delete(b.subscriptions, channel)
		for id, listener := range subscription.listeners {
			delete(subscription.listeners, id)
			close(listener)
		}
	}
	b.mu.Unlock()
	_ = subscription.pubsub.Close()
}

// RedisSubscriptionCount exposes the number of physical Redis Pub/Sub
// subscriptions for package tests and diagnostics.
func (b *PubSubBroker) RedisSubscriptionCount() int {
	b.mu.Lock()
	defer b.mu.Unlock()
	return len(b.subscriptions)
}

func (b *PubSubBroker) Close() error {
	b.cancel()

	b.mu.Lock()
	if b.closed {
		b.mu.Unlock()
		b.wg.Wait()
		return nil
	}
	b.closed = true
	subscriptions := make([]*sharedPubSub, 0, len(b.subscriptions))
	for channel, subscription := range b.subscriptions {
		delete(b.subscriptions, channel)
		for id, listener := range subscription.listeners {
			delete(subscription.listeners, id)
			close(listener)
		}
		subscriptions = append(subscriptions, subscription)
	}
	b.mu.Unlock()

	for _, subscription := range subscriptions {
		_ = subscription.pubsub.Close()
	}
	b.wg.Wait()
	return nil
}
