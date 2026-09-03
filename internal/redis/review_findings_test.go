package redis

import (
	"context"
	"encoding/json"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/openjobspec/ojs-backend-redis/internal/core"
)

func TestUniqueFingerprintCanonicalSelectors(t *testing.T) {
	argsA := json.RawMessage(`[{"tenant":"acme","payload":{"b":2,"a":1}}]`)
	argsB := json.RawMessage(`[ { "payload": { "a": 1, "b": 2 }, "tenant": "acme" } ]`)
	policyA := &core.UniquePolicy{Keys: []string{"args"}}
	policyB := &core.UniquePolicy{Keys: []string{"args"}}
	core.SetUniqueSelectors(policyA, []string{"tenant"}, nil)
	core.SetUniqueSelectors(policyB, []string{"tenant"}, nil)

	first, err := canonicalFingerprint(&core.Job{Type: "email.send", Args: argsA, Unique: policyA})
	if err != nil {
		t.Fatal(err)
	}
	second, err := canonicalFingerprint(&core.Job{Type: "email.send", Args: argsB, Unique: policyB})
	if err != nil {
		t.Fatal(err)
	}
	if first != second {
		t.Fatalf("semantically identical selected args produced %q and %q", first, second)
	}

	otherType, err := canonicalFingerprint(&core.Job{Type: "sms.send", Args: argsB, Unique: policyB})
	if err != nil {
		t.Fatal(err)
	}
	if first == otherType {
		t.Fatal("type must always participate in the unique fingerprint")
	}

	metaA := &core.UniquePolicy{Keys: []string{"meta"}}
	metaB := &core.UniquePolicy{Keys: []string{"meta"}}
	core.SetUniqueSelectors(metaA, nil, []string{"tenant"})
	core.SetUniqueSelectors(metaB, nil, []string{"tenant"})
	metaFirst, err := canonicalFingerprint(&core.Job{
		Type: "task.run", Meta: json.RawMessage(`{"tenant":"acme","trace":"one"}`), Unique: metaA,
	})
	if err != nil {
		t.Fatal(err)
	}
	metaSecond, err := canonicalFingerprint(&core.Job{
		Type: "task.run", Meta: json.RawMessage(`{"trace":"two","tenant":"acme"}`), Unique: metaB,
	})
	if err != nil {
		t.Fatal(err)
	}
	if metaFirst != metaSecond {
		t.Fatal("unselected metadata changed the unique fingerprint")
	}
}

func TestIntegrationUniqueTTLValidationAndReplaceSafety(t *testing.T) {
	b := testBackend(t)
	ctx := context.Background()

	noExpiry := &core.Job{
		Type: "unique.forever", Args: json.RawMessage(`[]`), Queue: "unique",
		Unique: &core.UniquePolicy{Keys: []string{"type"}},
	}
	if _, err := b.Push(ctx, noExpiry); err != nil {
		t.Fatal(err)
	}
	foreverFingerprint, _ := canonicalFingerprint(noExpiry)
	if ttl, err := b.client.PTTL(ctx, uniqueKey(foreverFingerprint)).Result(); err != nil || ttl != -1 {
		t.Fatalf("no-expiry unique PTTL = %v, err=%v; want -1", ttl, err)
	}

	windowed := &core.Job{
		Type: "unique.window", Args: json.RawMessage(`[]`), Queue: "unique",
		Unique: &core.UniquePolicy{Keys: []string{"type"}, Period: "PT0.25S"},
	}
	if _, err := b.Push(ctx, windowed); err != nil {
		t.Fatal(err)
	}
	windowFingerprint, _ := canonicalFingerprint(windowed)
	ttl, err := b.client.PTTL(ctx, uniqueKey(windowFingerprint)).Result()
	if err != nil || ttl <= 0 || ttl > 250*time.Millisecond {
		t.Fatalf("windowed unique PTTL = %v, err=%v", ttl, err)
	}

	invalid := &core.Job{
		Type: "unique.invalid", Args: json.RawMessage(`[]`), Queue: "unique",
		Unique: &core.UniquePolicy{Keys: []string{"unknown"}},
	}
	if _, err := b.Push(ctx, invalid); err == nil {
		t.Fatal("unknown unique selector was accepted")
	}
	if exists, _ := b.client.Exists(ctx, jobKey(invalid.ID)).Result(); exists != 0 {
		t.Fatal("invalid unique job was partially persisted")
	}

	seed := &core.Job{
		Type: "unique.replace", Args: json.RawMessage(`[]`), Queue: "replace",
		Unique: &core.UniquePolicy{Keys: []string{"type"}, OnConflict: "reject"},
	}
	if _, err := b.Push(ctx, seed); err != nil {
		t.Fatal(err)
	}
	if _, err := b.Fetch(ctx, []string{"replace"}, 1, "worker", 0); err != nil {
		t.Fatal(err)
	}
	replacement := &core.Job{
		Type: "unique.replace", Args: json.RawMessage(`[]`), Queue: "replace",
		Unique: &core.UniquePolicy{Keys: []string{"type"}, OnConflict: "replace"},
	}
	if _, err := b.Push(ctx, replacement); err == nil {
		t.Fatal("active unique predecessor was replaced")
	}
	if exists, _ := b.client.Exists(ctx, jobKey(replacement.ID)).Result(); exists != 0 {
		t.Fatal("rejected active replacement was persisted")
	}
}

func TestIntegrationConcurrentUniquePoliciesHaveOneOwner(t *testing.T) {
	for _, policy := range []string{"reject", "ignore", "replace"} {
		t.Run(policy, func(t *testing.T) {
			b := testBackend(t)
			ctx := context.Background()
			if policy == "replace" {
				if _, err := b.Push(ctx, &core.Job{
					Type: "unique.concurrent", Args: json.RawMessage(`[]`), Queue: "unique-race",
					Unique: &core.UniquePolicy{Keys: []string{"type"}, OnConflict: "reject"},
				}); err != nil {
					t.Fatal(err)
				}
			}

			const workers = 32
			start := make(chan struct{})
			var wait sync.WaitGroup
			var successes atomic.Int64
			ids := make(chan string, workers)
			for index := 0; index < workers; index++ {
				wait.Add(1)
				go func(index int) {
					defer wait.Done()
					<-start
					created, err := b.Push(ctx, &core.Job{
						Type: "unique.concurrent", Args: json.RawMessage(`[]`), Queue: "unique-race",
						Meta:   json.RawMessage(fmt.Sprintf(`{"index":%d}`, index)),
						Unique: &core.UniquePolicy{Keys: []string{"type"}, OnConflict: policy},
					})
					if err == nil {
						successes.Add(1)
						ids <- created.ID
					}
				}(index)
			}
			close(start)
			wait.Wait()
			close(ids)

			if policy == "ignore" && successes.Load() != workers {
				t.Fatalf("ignore successes = %d, want %d", successes.Load(), workers)
			}
			if policy == "reject" && successes.Load() != 1 {
				t.Fatalf("reject successes = %d, want 1", successes.Load())
			}
			if policy == "replace" && successes.Load() != 1 {
				t.Fatalf("replace successes = %d, want 1", successes.Load())
			}
			if available, err := b.client.ZCard(ctx, queueAvailableKey("unique-race")).Result(); err != nil || available != 1 {
				t.Fatalf("available owners = %d, err=%v; want 1", available, err)
			}

			fingerprint, _ := canonicalFingerprint(&core.Job{
				Type:   "unique.concurrent",
				Unique: &core.UniquePolicy{Keys: []string{"type"}},
			})
			owner, err := b.client.Get(ctx, uniqueKey(fingerprint)).Result()
			if err != nil {
				t.Fatal(err)
			}
			if member, _ := b.client.ZScore(ctx, queueAvailableKey("unique-race"), owner).Result(); member == 0 {
				// Score can only be zero for a malformed entry; all real scores
				// are positive and the call returning nil proves ownership.
				t.Fatalf("unique owner %q is not the available job", owner)
			}
		})
	}
}

func TestIntegrationPushBatchIsAllOrNothing(t *testing.T) {
	t.Run("later unique conflict", func(t *testing.T) {
		b := testBackend(t)
		ctx := context.Background()
		if _, err := b.Push(ctx, &core.Job{
			Type: "batch.unique", Args: json.RawMessage(`[]`), Queue: "batch",
			Unique: &core.UniquePolicy{Keys: []string{"type"}},
		}); err != nil {
			t.Fatal(err)
		}
		first := &core.Job{Type: "batch.first", Args: json.RawMessage(`[]`), Queue: "batch"}
		second := &core.Job{
			Type: "batch.unique", Args: json.RawMessage(`[]`), Queue: "batch",
			Unique: &core.UniquePolicy{Keys: []string{"type"}},
		}
		if _, err := b.PushBatch(ctx, []*core.Job{first, second}); err == nil {
			t.Fatal("batch conflict was accepted")
		}
		if exists, _ := b.client.Exists(ctx, jobKey(first.ID)).Result(); exists != 0 {
			t.Fatal("earlier batch item was partially committed")
		}
	})

	t.Run("later wrong type", func(t *testing.T) {
		b := testBackend(t)
		ctx := context.Background()
		if err := b.client.Set(ctx, queueAvailableKey("broken"), "wrong-type", 0).Err(); err != nil {
			t.Fatal(err)
		}
		first := &core.Job{Type: "batch.good", Args: json.RawMessage(`[]`), Queue: "good"}
		second := &core.Job{Type: "batch.bad", Args: json.RawMessage(`[]`), Queue: "broken"}
		if _, err := b.PushBatch(ctx, []*core.Job{first, second}); err == nil {
			t.Fatal("WRONGTYPE batch was accepted")
		}
		if exists, _ := b.client.Exists(ctx, jobKey(first.ID)).Result(); exists != 0 {
			t.Fatal("batch committed before a later WRONGTYPE failure")
		}
	})

	t.Run("scheduled and available", func(t *testing.T) {
		b := testBackend(t)
		ctx := context.Background()
		scheduled := &core.Job{
			Type: "batch.scheduled", Args: json.RawMessage(`[]`), Queue: "mixed",
			ScheduledAt: core.FormatTime(time.Now().Add(time.Hour)),
		}
		available := &core.Job{Type: "batch.available", Args: json.RawMessage(`[]`), Queue: "mixed"}
		if _, err := b.PushBatch(ctx, []*core.Job{scheduled, available}); err != nil {
			t.Fatal(err)
		}
		if score, err := b.client.ZScore(ctx, scheduledKey(), scheduled.ID).Result(); err != nil || score == 0 {
			t.Fatalf("scheduled item missing: score=%v err=%v", score, err)
		}
		if score, err := b.client.ZScore(ctx, queueAvailableKey("mixed"), available.ID).Result(); err != nil || score == 0 {
			t.Fatalf("available item missing: score=%v err=%v", score, err)
		}
	})
}

func TestIntegrationConcurrentBatchesDoNotLeakLosers(t *testing.T) {
	b := testBackend(t)
	ctx := context.Background()
	const batches = 24
	start := make(chan struct{})
	var wait sync.WaitGroup
	var successes atomic.Int64
	for index := 0; index < batches; index++ {
		wait.Add(1)
		go func(index int) {
			defer wait.Done()
			<-start
			_, err := b.PushBatch(ctx, []*core.Job{
				{Type: "batch.normal", Args: json.RawMessage(fmt.Sprintf(`[%d]`, index)), Queue: "batch-race"},
				{
					Type: "batch.owner", Args: json.RawMessage(`[]`), Queue: "batch-race",
					Unique: &core.UniquePolicy{Keys: []string{"type"}},
				},
			})
			if err == nil {
				successes.Add(1)
			}
		}(index)
	}
	close(start)
	wait.Wait()
	if successes.Load() != 1 {
		t.Fatalf("successful batches = %d, want 1", successes.Load())
	}
	if jobs, err := b.client.Keys(ctx, "ojs:job:*").Result(); err != nil || len(jobs) != 2 {
		t.Fatalf("persisted jobs = %v, err=%v; want exactly winning batch", jobs, err)
	}
}

func TestIntegrationVisibilityTimeoutCountsAttemptsAndExhausts(t *testing.T) {
	b := testBackend(t)
	ctx := context.Background()
	maxAttempts := 2
	visibility := 20
	job, err := b.Push(ctx, &core.Job{
		Type: "visibility.crash", Args: json.RawMessage(`[]`), Queue: "visibility",
		MaxAttempts: &maxAttempts, VisibilityTimeoutMs: &visibility,
		Retry: &core.RetryPolicy{MaxAttempts: maxAttempts, OnExhaustion: "dead_letter"},
	})
	if err != nil {
		t.Fatal(err)
	}

	for attempt := 1; attempt <= maxAttempts; attempt++ {
		fetched, err := b.Fetch(ctx, []string{"visibility"}, 1, fmt.Sprintf("worker-%d", attempt), 0)
		if err != nil || len(fetched) != 1 {
			t.Fatalf("attempt %d fetch = %v, %v", attempt, fetched, err)
		}
		if fetched[0].Attempt != attempt {
			t.Fatalf("attempt = %d, want %d", fetched[0].Attempt, attempt)
		}
		time.Sleep(30 * time.Millisecond)
		if err := b.RequeueStalled(ctx); err != nil {
			t.Fatal(err)
		}
	}

	info, err := b.Info(ctx, job.ID)
	if err != nil {
		t.Fatal(err)
	}
	if info.State != core.StateDiscarded || info.Attempt != maxAttempts || len(info.Errors) != maxAttempts {
		t.Fatalf("exhausted job = %+v", info)
	}
	if member, err := b.client.ZScore(ctx, deadKey(), job.ID).Result(); err != nil || member == 0 {
		t.Fatalf("dead-letter membership score=%v err=%v", member, err)
	}
	if fetched, err := b.Fetch(ctx, []string{"visibility"}, 1, "worker-final", 0); err != nil || len(fetched) != 0 {
		t.Fatalf("discarded job was fetched again: %v, %v", fetched, err)
	}
}

func TestIntegrationCancelWorkflowOutcomeRecoversExactlyOnce(t *testing.T) {
	b := testBackend(t)
	ctx := context.Background()
	workflow, err := b.CreateWorkflow(ctx, &core.WorkflowRequest{
		Type: "batch",
		Jobs: []core.WorkflowJobRequest{{Name: "job", Type: "workflow.cancel", Args: json.RawMessage(`[]`)}},
		Callbacks: &core.WorkflowCallbacks{
			OnComplete: &core.WorkflowCallback{Type: "workflow.callback", Args: json.RawMessage(`[]`)},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	jobIDs, err := b.client.LRange(ctx, workflowKey(workflow.ID)+":jobs", 0, -1).Result()
	if err != nil || len(jobIDs) != 1 {
		t.Fatalf("workflow jobs = %v, %v", jobIDs, err)
	}
	jobID := jobIDs[0]

	if err := b.client.Set(ctx, workflowAppliedKey(workflow.ID), "wrong-type", 0).Err(); err != nil {
		t.Fatal(err)
	}
	if _, err := b.Cancel(ctx, jobID); err == nil {
		t.Fatal("expected post-transition workflow failure")
	}
	if job, _ := b.Info(ctx, jobID); job.State != core.StateCancelled {
		t.Fatalf("cancel transition was not durable: %+v", job)
	}
	if exists, _ := b.client.HExists(ctx, workflowPendingOutcomesKey(), jobID).Result(); !exists {
		t.Fatal("durable workflow outcome marker was lost")
	}

	if err := b.client.Del(ctx, workflowAppliedKey(workflow.ID)).Err(); err != nil {
		t.Fatal(err)
	}
	if _, err := b.Cancel(ctx, jobID); err != nil {
		t.Fatalf("recovery cancel: %v", err)
	}
	updated, err := b.GetWorkflow(ctx, workflow.ID)
	if err != nil || updated.State != "failed" {
		t.Fatalf("workflow after cancellation = %+v, %v", updated, err)
	}
	callbacks, err := b.client.ZRange(ctx, queueAvailableKey("default"), 0, -1).Result()
	if err != nil {
		t.Fatal(err)
	}
	var callbackCount int
	for _, candidate := range callbacks {
		job, infoErr := b.Info(ctx, candidate)
		if infoErr == nil && job.Type == "workflow.callback" {
			callbackCount++
		}
	}
	if callbackCount != 1 {
		t.Fatalf("callback count = %d, want 1", callbackCount)
	}
	if _, err := b.Cancel(ctx, jobID); err == nil {
		t.Fatal("fully recovered duplicate cancel should conflict")
	}
}

func TestIntegrationTransitionWrongTypeIsAtomic(t *testing.T) {
	t.Run("fetch", func(t *testing.T) {
		b := testBackend(t)
		ctx := context.Background()
		job, err := b.Push(ctx, &core.Job{Type: "wrong.fetch", Args: json.RawMessage(`[]`), Queue: "wrong-fetch"})
		if err != nil {
			t.Fatal(err)
		}
		if err := b.client.Set(ctx, queueActiveKey("wrong-fetch"), "wrong", 0).Err(); err != nil {
			t.Fatal(err)
		}
		if _, err := b.Fetch(ctx, []string{"wrong-fetch"}, 1, "worker", 0); err == nil {
			t.Fatal("fetch WRONGTYPE was swallowed")
		}
		info, _ := b.Info(ctx, job.ID)
		if info.State != core.StateAvailable {
			t.Fatalf("job state = %s, want available", info.State)
		}
		if _, err := b.client.ZScore(ctx, queueAvailableKey("wrong-fetch"), job.ID).Result(); err != nil {
			t.Fatal("job was popped before WRONGTYPE was reported")
		}
	})

	t.Run("ack", func(t *testing.T) {
		b := testBackend(t)
		ctx := context.Background()
		job, _ := b.Push(ctx, &core.Job{Type: "wrong.ack", Args: json.RawMessage(`[]`), Queue: "wrong-ack"})
		_, _ = b.Fetch(ctx, []string{"wrong-ack"}, 1, "worker", 0)
		if err := b.client.Set(ctx, queueCompletedKey("wrong-ack"), "not-an-integer", 0).Err(); err != nil {
			t.Fatal(err)
		}
		if _, err := b.Ack(ctx, job.ID, nil); err == nil {
			t.Fatal("ack WRONGTYPE/integer failure was accepted")
		}
		info, _ := b.Info(ctx, job.ID)
		if info.State != core.StateActive {
			t.Fatalf("ack partially completed job: %+v", info)
		}
		if _, err := b.client.Get(ctx, visibilityKey(job.ID)).Result(); err != nil {
			t.Fatal("ack deleted visibility before failure")
		}
	})

	t.Run("batch replacement", func(t *testing.T) {
		b := testBackend(t)
		ctx := context.Background()
		seed, _ := b.Push(ctx, &core.Job{
			Type: "wrong.replace", Args: json.RawMessage(`[]`), Queue: "seed",
			Unique: &core.UniquePolicy{Keys: []string{"type"}},
		})
		if err := b.client.Set(ctx, queueAvailableKey("broken-replacement"), "wrong", 0).Err(); err != nil {
			t.Fatal(err)
		}
		replacement := &core.Job{
			Type: "wrong.replace", Args: json.RawMessage(`[]`), Queue: "broken-replacement",
			Unique: &core.UniquePolicy{Keys: []string{"type"}, OnConflict: "replace"},
		}
		if _, err := b.Push(ctx, replacement); err == nil {
			t.Fatal("replacement WRONGTYPE was accepted")
		}
		persisted, _ := b.Info(ctx, seed.ID)
		if persisted.State != core.StateAvailable {
			t.Fatalf("predecessor was partially cancelled: %+v", persisted)
		}
	})

	t.Run("cancel", func(t *testing.T) {
		b := testBackend(t)
		ctx := context.Background()
		job, _ := b.Push(ctx, &core.Job{Type: "wrong.cancel", Args: json.RawMessage(`[]`), Queue: "wrong-cancel"})
		if err := b.client.Set(ctx, scheduledKey(), "wrong", 0).Err(); err != nil {
			t.Fatal(err)
		}
		if _, err := b.Cancel(ctx, job.ID); err == nil {
			t.Fatal("cancel WRONGTYPE was accepted")
		}
		info, _ := b.Info(ctx, job.ID)
		if info.State != core.StateAvailable {
			t.Fatalf("cancel partially transitioned job: %+v", info)
		}
	})

	t.Run("nack retry", func(t *testing.T) {
		b := testBackend(t)
		ctx := context.Background()
		maxAttempts := 3
		job, _ := b.Push(ctx, &core.Job{
			Type: "wrong.nack", Args: json.RawMessage(`[]`), Queue: "wrong-nack",
			MaxAttempts: &maxAttempts,
		})
		_, _ = b.Fetch(ctx, []string{"wrong-nack"}, 1, "worker", 0)
		if err := b.client.Set(ctx, retryKey(), "wrong", 0).Err(); err != nil {
			t.Fatal(err)
		}
		if _, err := b.Nack(ctx, job.ID, &core.JobError{Message: "retry"}, false); err == nil {
			t.Fatal("nack retry WRONGTYPE was accepted")
		}
		info, _ := b.Info(ctx, job.ID)
		if info.State != core.StateActive {
			t.Fatalf("nack partially transitioned job: %+v", info)
		}
	})

	t.Run("visibility recovery", func(t *testing.T) {
		b := testBackend(t)
		ctx := context.Background()
		visibility := 1
		job, _ := b.Push(ctx, &core.Job{
			Type: "wrong.visibility", Args: json.RawMessage(`[]`), Queue: "wrong-visibility",
			VisibilityTimeoutMs: &visibility,
		})
		_, _ = b.Fetch(ctx, []string{"wrong-visibility"}, 1, "worker", 0)
		if err := b.client.Set(ctx, queueAvailableKey("wrong-visibility"), "wrong", 0).Err(); err != nil {
			t.Fatal(err)
		}
		time.Sleep(5 * time.Millisecond)
		if err := b.RequeueStalled(ctx); err == nil {
			t.Fatal("visibility recovery WRONGTYPE was swallowed")
		}
		info, _ := b.Info(ctx, job.ID)
		if info.State != core.StateActive {
			t.Fatalf("visibility recovery partially transitioned job: %+v", info)
		}
	})

	t.Run("promotion", func(t *testing.T) {
		b := testBackend(t)
		ctx := context.Background()
		job, _ := b.Push(ctx, &core.Job{
			Type: "wrong.promote", Args: json.RawMessage(`[]`), Queue: "wrong-promote",
			ScheduledAt: core.FormatTime(time.Now().Add(20 * time.Millisecond)),
		})
		if err := b.client.Set(ctx, queueAvailableKey("wrong-promote"), "wrong", 0).Err(); err != nil {
			t.Fatal(err)
		}
		time.Sleep(30 * time.Millisecond)
		if err := b.PromoteScheduled(ctx); err == nil {
			t.Fatal("promotion WRONGTYPE was accepted")
		}
		info, _ := b.Info(ctx, job.ID)
		if info.State != core.StateScheduled {
			t.Fatalf("promotion partially transitioned job: %+v", info)
		}
		if _, err := b.client.ZScore(ctx, scheduledKey(), job.ID).Result(); err != nil {
			t.Fatal("promotion removed source entry before failure")
		}
	})
}

func TestIntegrationPubSubMultiplexesAndRefCounts(t *testing.T) {
	b := testBackend(t)
	broker := NewPubSubBroker(b.Client())
	t.Cleanup(func() { _ = broker.Close() })

	first, unsubscribeFirst, err := broker.SubscribeQueue("shared")
	if err != nil {
		t.Fatal(err)
	}
	second, unsubscribeSecond, err := broker.SubscribeQueue("shared")
	if err != nil {
		t.Fatal(err)
	}
	if count := broker.RedisSubscriptionCount(); count != 1 {
		t.Fatalf("physical subscriptions = %d, want 1", count)
	}

	event := core.NewStateChangedEvent("job", "shared", "task", "available", "active")
	if err := broker.PublishJobEvent(event); err != nil {
		t.Fatal(err)
	}
	for index, channel := range []<-chan *core.JobEvent{first, second} {
		select {
		case received := <-channel:
			if received.JobID != "job" {
				t.Fatalf("listener %d received %+v", index, received)
			}
		case <-time.After(time.Second):
			t.Fatalf("listener %d did not receive event", index)
		}
	}

	unsubscribeFirst()
	if count := broker.RedisSubscriptionCount(); count != 1 {
		t.Fatalf("subscription closed before last listener: %d", count)
	}
	unsubscribeSecond()
	deadline := time.Now().Add(time.Second)
	for broker.RedisSubscriptionCount() != 0 && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	if count := broker.RedisSubscriptionCount(); count != 0 {
		t.Fatalf("physical subscriptions after final unsubscribe = %d", count)
	}
}

func TestIntegrationPubSubConcurrentUnsubscribe(t *testing.T) {
	b := testBackend(t)
	broker := NewPubSubBroker(b.Client())
	defer broker.Close()

	const listeners = 100
	unsubscribes := make([]func(), 0, listeners)
	for index := 0; index < listeners; index++ {
		_, unsubscribe, err := broker.SubscribeAll()
		if err != nil {
			t.Fatal(err)
		}
		unsubscribes = append(unsubscribes, unsubscribe)
	}
	if broker.RedisSubscriptionCount() != 1 {
		t.Fatal("same-channel subscribers were not multiplexed")
	}
	var wait sync.WaitGroup
	for _, unsubscribe := range unsubscribes {
		wait.Add(1)
		go func(unsubscribe func()) {
			defer wait.Done()
			unsubscribe()
			unsubscribe()
		}(unsubscribe)
	}
	wait.Wait()
	if broker.RedisSubscriptionCount() != 0 {
		t.Fatal("concurrent unsubscribe leaked a Redis subscription")
	}
}
