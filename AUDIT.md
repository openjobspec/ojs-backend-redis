# AUDIT — Redis backend final review remediation

Branch: `refactor/clean-code-srp`

All work remains unstaged. No commit was created and no sibling repository was
modified. Existing public HTTP routes, protobuf/schema definitions, established
Redis key names, environment variables, service/image identity, and configuration
precedence remain unchanged. New Redis keys are internal workflow-effect/outcome
suffixes and a short-lived unique-replace lock; existing key formats are preserved.

## Review findings implemented

1. **gRPC authentication**
   - One configured API-key/OIDC authenticator instance is shared by HTTP, unary
     gRPC, and streaming gRPC. OIDC discovery/JWKS cache state is therefore reused.
   - Only OJS health, standard gRPC health, and v1/v1alpha reflection methods bypass
     authentication.
   - HTTP 401/403 semantics and structured OJS metadata are mapped to
     `Unauthenticated`/`PermissionDenied` plus `google.rpc.ErrorInfo`.
   - Live bufconn tests cover authenticated/unauthenticated unary and streaming RPCs.

2. **Unique policy**
   - Fingerprints are SHA-256 over deterministic canonical JSON and always contain
     `type`, even when omitted from `keys`.
   - `type`, `queue`, full/selected `args`, and selected `meta` are supported.
     HTTP `args_keys`/`meta_keys` survive the shared dependency's older type through
     filtered internal entries; protobuf round-trips expose the original fields.
   - Unknown/duplicate selectors, missing `meta_keys`, nonexistent selectors,
     invalid states/conflict modes, and invalid periods are rejected before writes.
   - Omitted `period` uses no expiry; configured periods use exact millisecond PX TTL.
   - Replace is one Lua transaction: compare owner, reject active/ineligible jobs,
     cancel/remove the eligible predecessor, persist/index the replacement, and move
     the unique claim. A short-lived replace lock makes a concurrent burst elect one
     replacement owner.
   - Real Redis concurrency tests cover reject/ignore/replace.

3. **Atomic `PushBatch`**
   - Every job is prepared and validated before mutation.
   - One Lua script performs a read-only key-type/conflict planning pass, then commits
     all hashes, scheduled/available indexes, queue registrations, parent indexes,
     rate-limit settings, unique claims, and eligible replacements.
   - Any later-item conflict or WRONGTYPE error leaves zero batch jobs/reservations.
   - Tests cover later unique conflict, later WRONGTYPE, scheduled+available mixes,
     and 24 concurrent competing batches.

4. **Attempts and visibility**
   - `fetch.lua` increments `attempt` in the successful available→active claim.
   - NACK no longer increments a second time; retry/discard decisions use the claimed
     attempt and support unlimited (`max_attempts=0`) retries.
   - Visibility expiry records a structured `visibility_timeout` failure/history.
     Remaining attempts requeue; exhaustion discards and honors `dead_letter`.
   - Crash/reclaim tests verify attempts 1→2, error history, exhaustion, DLQ routing,
     and no post-exhaustion delivery.

5. **gRPC lease controls**
   - Fetch and StreamJobs pass override `0`, preserving per-job visibility.
   - Per-job heartbeat validates job ID, worker ID, current state, and positive
     `extend_by`; Lua verifies ownership and returns the exact stored deadline.
   - Live tests cover job-level visibility, exact heartbeat deadline, zero duration,
     and wrong-worker rejection.

6. **gRPC flow control**
   - Unary `count` and stream `max_concurrent` are capped at 100.
   - StreamJobs tracks outstanding IDs, reconciles state/worker ownership after
     ACK/NACK/expiry, and fetches one job per send.
   - Confirmed outstanding jobs are requeued on stream exit; an ambiguously failed
     send is left to visibility recovery.
   - Live max=1 tests cover repeated delivery after ACK, NACK, and expiry.

7. **gRPC option projection**
   - Unary, batch, and batch-default options now cover queue, priority, schedule,
     timeout, TTL/expires, tags, trace/meta, max attempts, complete retry policy,
     complete unique policy, and visibility.
   - Per-job batch values override defaults for every representable protobuf field.
   - Invalid durations, retry values, unique enums/states/selectors, and unsupported
     values return `InvalidArgument`; batch conversion fails before backend writes.
   - Converter and live RPC tests verify persistence, GetJob round-trip, and NACK use
     of persisted retry/non-retryable/on-exhaustion fields.

8. **Shutdown**
   - `GracefulStop` runs asynchronously under `ShutdownTimeout`.
   - Deadline expiry forces `Stop`; bounded HTTP shutdown always runs concurrently.
   - Fatal listener errors and signals both execute the same shutdown path.
   - A live idle health-watch stream test proves forced shutdown returns on time.

9. **Metrics**
   - Unmatched routes use fixed label `<unmatched>`.
   - A 200-random-404 test produces exactly one Prometheus series.
   - Authentication remains before the new request-body unique-selector adapter.

10. **WebSocket/PubSub**
    - A documented 64-subscription per-connection ceiling bounds goroutines/buffers.
    - Queue channels require an exact `ListQueues` registration, rather than
      `QueueStats`' zero-valued default.
    - The Redis broker multiplexes/refcounts listeners for the same logical channel
      onto one physical Pub/Sub subscription.
    - Disconnect/unsubscribe paths are idempotent and race-tested with 100 listeners.

11. **Workflow cancellation/recovery**
    - ACK, terminal NACK, visibility exhaustion, direct Cancel, and unique replacement
      atomically persist a workflow-outcome marker with the job transition.
    - Workflow accounting uses a per-workflow applied-job set, so every terminal job
      advances counters exactly once.
    - Next chain steps and batch callbacks are durable effects with preassigned IDs.
      Dispatch retries reconcile an existing matching job, preventing duplicate
      callbacks after a crash between enqueue and effect acknowledgement.
    - The scheduler drains pending outcomes/effects. A real Redis fault-injection test
      cancels durably, fails post-transition processing, recovers on retry, and fires
      the batch callback exactly once.

12. **Lua transition atomicity**
    - Fetch, ACK, cancel, NACK paths, visibility recovery, promotion, DLQ retry,
      uniqueness, workflow advancement/effect completion, heartbeat, and batch push
      preflight key types before their first relevant mutation.
    - Go propagates script errors instead of silently returning empty/partial success.
    - WRONGTYPE tests prove no partial pop, completion, cancellation, retry,
      visibility recovery, promotion, batch creation, or replacement.

13. **Earlier clean-code changes retained**
    - golangci-lint v2 configuration/CI compatibility, standalone module declaration,
      WebSocket event-ID formatting, cron timezone recurrence, codec/NACK/Push/Fetch
      SRP refactors, and prior regression tests remain intact.

## Verification gates

| Gate | Command | Result |
|---|---|---|
| Changed-file formatting | `gofmt -l <all changed Go files>` | clean |
| Diff validation | `git diff --check` | pass |
| Standalone build | `GOWORK=off go build ./...` | pass |
| Make build | `make build` | pass |
| Vet | `GOWORK=off go vet ./...` | pass |
| Lint | `make lint` (`golangci-lint v2.12.2`) | **0 issues** |
| Full race/coverage | `REDIS_URL=redis://127.0.0.1:16379 GOWORK=off go test ./... -race -cover -count=1` | pass |
| Make test | `REDIS_URL=... GOWORK=off make test` | pass |
| Testcontainers + race | `GOWORK=off go test -tags integration ./internal/redis/... -race -count=1` | pass (`28.053s`) |
| Redis concurrency stress | unique/batch/PubSub tests, `-race -count=25` | pass |
| gRPC/realtime stress | auth/lease/flow/WS tests, `-race -count=10` | pass |

Final package coverage from the full race gate:

- `internal/redis`: **60.3%**
- `internal/grpc`: **57.8%**
- `internal/api`: **47.5%**
- `internal/server`: **86.9%**
- `internal/scheduler`: **100.0%**
- `internal/metrics`: **100.0%**

## Conformance results

- HTTP level-0 aggregate: **107 PASS / 45 FAIL / 0 ERROR** out of 152.
  The two lifecycle failures previously called out (`L0-LC-006`,
  `L0-LC-014`) now pass, improving the prior result from 105/47.
- HTTP unique category (L4): **6/6 pass**.
- HTTP chain category (L3): **5/5 pass**.
- HTTP batch category (L3): **5/5 pass**.
- gRPC level-0 aggregate: **25/152 pass**; see runner blockers below.
- gRPC unique category: **2/6 pass**; reject and replace pass, while four tests
  are blocked by runner mapping/assertion defects described below.

## Genuine blockers / non-product failures

1. Several level-1 HTTP fixtures use job types containing hyphens inside type
   segments (for example `visibility.test.timeout-requeue` and
   `retry.test.attempt-counter`). Those violate the preserved public type schema
   `[a-z][a-z0-9_]*(\.[a-z][a-z0-9_]*)*`, so enqueue correctly returns 400 before
   the visibility/attempt scenario can run.
2. The gRPC conformance adapter reads `unique.key`, while the suites send the
   specification field `unique.keys`; it parses ISO-8601 values such as `PT2S`
   with Go's `time.ParseDuration`, silently dropping the period. This directly
   causes the gRPC unique period/type+args failures.
3. The gRPC runner reuses HTTP status/body assertions for protobuf responses
   (for example expecting HTTP-style `id/state` in `AckResponse`, which only
   carries `acknowledged`, and expecting HTTP 200 vs 201 distinctions from an OK
   gRPC status). Aggregate gRPC totals therefore do not accurately measure the
   server binding. Live protobuf round-trip tests cover the requested paths.
4. The remaining 45 HTTP level-0 aggregate failures are unsupported optional
   extension/control-plane suites (encryption, multi-tenancy, webhooks, progress,
   schema extensions, etc.), not regressions in the requested Redis/gRPC/job
   lifecycle work.

There are no known blockers in the requested implementation itself.
