package grpc

import (
	"context"
	"net"
	"net/url"
	"os"
	"testing"
	"time"

	"github.com/openjobspec/ojs-backend-redis/internal/auth"
	redisbackend "github.com/openjobspec/ojs-backend-redis/internal/redis"
	ojsv1 "github.com/openjobspec/ojs-proto/gen/go/ojs/v1"
	"google.golang.org/genproto/googleapis/rpc/errdetails"
	grpcgo "google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/structpb"
)

const testAPIKey = "grpc-review-secret-key"

type liveGRPCTestServer struct {
	backend *redisbackend.RedisBackend
	client  ojsv1.OJSServiceClient
	conn    *grpcgo.ClientConn
	server  *grpcgo.Server
}

func newLiveGRPCTestServer(t *testing.T, authenticated bool) *liveGRPCTestServer {
	t.Helper()
	redisURL := os.Getenv("REDIS_URL")
	if redisURL == "" {
		t.Skip("REDIS_URL not set")
	}
	parsedURL, err := url.Parse(redisURL)
	if err != nil {
		t.Fatal(err)
	}
	// Package tests run concurrently under `go test ./...`; use a dedicated
	// Redis database so another package's FlushDB cannot invalidate live RPCs.
	parsedURL.Path = "/14"
	redisURL = parsedURL.String()
	backend, err := redisbackend.New(redisbackend.BackendConfig{RedisURL: redisURL})
	if err != nil {
		t.Skipf("Redis unavailable: %v", err)
	}
	if err := backend.Client().FlushDB(context.Background()).Err(); err != nil {
		t.Fatal(err)
	}

	var authenticator *auth.Authenticator
	if authenticated {
		authenticator = auth.NewAPIKey(testAPIKey)
	}
	server := grpcgo.NewServer(
		grpcgo.UnaryInterceptor(UnaryAuthInterceptor(authenticator)),
		grpcgo.StreamInterceptor(StreamAuthInterceptor(authenticator)),
	)
	Register(server, backend)
	listener := bufconn.Listen(4 << 20)
	go func() { _ = server.Serve(listener) }()

	conn, err := grpcgo.NewClient(
		"passthrough:///bufnet",
		grpcgo.WithContextDialer(func(context.Context, string) (net.Conn, error) {
			return listener.Dial()
		}),
		grpcgo.WithTransportCredentials(insecure.NewCredentials()),
	)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_ = conn.Close()
		server.Stop()
		_ = listener.Close()
		_ = backend.Close()
	})
	return &liveGRPCTestServer{
		backend: backend,
		client:  ojsv1.NewOJSServiceClient(conn),
		conn:    conn,
		server:  server,
	}
}

func authorizedContext(ctx context.Context) context.Context {
	return metadata.AppendToOutgoingContext(ctx, "authorization", "Bearer "+testAPIKey)
}

func TestGRPCAuthProtectsUnaryAndStreamingRPCs(t *testing.T) {
	live := newLiveGRPCTestServer(t, true)

	if _, err := live.client.Health(context.Background(), &ojsv1.HealthRequest{}); err != nil {
		t.Fatalf("health should be unauthenticated: %v", err)
	}
	if _, err := live.client.Manifest(context.Background(), &ojsv1.ManifestRequest{}); status.Code(err) != codes.Unauthenticated {
		t.Fatalf("manifest without auth code = %v", status.Code(err))
	} else {
		assertAuthErrorInfo(t, err, "unauthorized")
	}
	wrong := metadata.AppendToOutgoingContext(context.Background(), "authorization", "Bearer wrong")
	if _, err := live.client.Manifest(wrong, &ojsv1.ManifestRequest{}); status.Code(err) != codes.PermissionDenied {
		t.Fatalf("manifest with wrong key code = %v", status.Code(err))
	} else {
		assertAuthErrorInfo(t, err, "forbidden")
	}
	if _, err := live.client.Manifest(authorizedContext(context.Background()), &ojsv1.ManifestRequest{}); err != nil {
		t.Fatalf("authenticated manifest: %v", err)
	}

	stream, err := live.client.StreamJobs(context.Background(), &ojsv1.StreamJobsRequest{
		Queues: []string{"auth"}, WorkerId: "worker", MaxConcurrent: 1,
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := stream.Recv(); status.Code(err) != codes.Unauthenticated {
		t.Fatalf("stream without auth code = %v", status.Code(err))
	}

	ctx, cancel := context.WithTimeout(authorizedContext(context.Background()), 3*time.Second)
	defer cancel()
	enqueued, err := live.client.Enqueue(ctx, &ojsv1.EnqueueRequest{
		Type: "grpc.auth", Options: &ojsv1.EnqueueOptions{Queue: "auth"},
	})
	if err != nil {
		t.Fatal(err)
	}
	authenticatedStream, err := live.client.StreamJobs(ctx, &ojsv1.StreamJobsRequest{
		Queues: []string{"auth"}, WorkerId: "worker", MaxConcurrent: 1,
	})
	if err != nil {
		t.Fatal(err)
	}
	delivered, err := authenticatedStream.Recv()
	if err != nil || delivered.Id != enqueued.Job.Id {
		t.Fatalf("authenticated stream delivered %+v, %v", delivered, err)
	}
}

func TestGRPCAuthExemptionsAreLimitedToHealthAndReflection(t *testing.T) {
	for _, method := range []string{
		"/grpc.health.v1.Health/Check",
		"/grpc.health.v1.Health/Watch",
		ojsv1.OJSService_Health_FullMethodName,
		"/grpc.reflection.v1.ServerReflection/ServerReflectionInfo",
		"/grpc.reflection.v1alpha.ServerReflection/ServerReflectionInfo",
	} {
		if !grpcMethodAllowsUnauthenticated(method) {
			t.Fatalf("%s should be exempt", method)
		}
	}
	if grpcMethodAllowsUnauthenticated(ojsv1.OJSService_Manifest_FullMethodName) {
		t.Fatal("Manifest must require authentication")
	}
}

func assertAuthErrorInfo(t *testing.T, err error, code string) {
	t.Helper()
	for _, detail := range status.Convert(err).Details() {
		if info, ok := detail.(*errdetails.ErrorInfo); ok {
			if info.Domain != "openjobspec.org" || info.Metadata["ojs_code"] != code {
				t.Fatalf("auth ErrorInfo = %+v", info)
			}
			return
		}
	}
	t.Fatal("authentication error has no ErrorInfo")
}

func TestGRPCOptionsRoundTripAndNackPersistence(t *testing.T) {
	live := newLiveGRPCTestServer(t, false)
	ctx := context.Background()
	arg, _ := structpb.NewValue(map[string]any{"tenant": "acme", "payload": "one"})
	meta, _ := structpb.NewStruct(map[string]any{"tenant": "acme", "source": "grpc"})
	before := time.Now()
	response, err := live.client.Enqueue(ctx, &ojsv1.EnqueueRequest{
		Type: "grpc.options",
		Args: []*structpb.Value{arg},
		Options: &ojsv1.EnqueueOptions{
			Queue:    "grpc-options",
			Priority: 8,
			Timeout:  durationpb.New(45 * time.Second),
			Retry: &ojsv1.RetryPolicy{
				MaxAttempts:        4,
				InitialInterval:    durationpb.New(2 * time.Second),
				BackoffCoefficient: 3,
				MaxInterval:        durationpb.New(time.Minute),
				Jitter:             true,
				NonRetryableErrors: []string{"fatal"},
				OnExhaustion:       "dead_letter",
			},
			Unique: &ojsv1.UniquePolicy{
				Key:        []string{"queue", "args", "meta"},
				ArgsKeys:   []string{"tenant"},
				MetaKeys:   []string{"tenant"},
				Period:     durationpb.New(10 * time.Minute),
				OnConflict: ojsv1.UniqueConflictAction_UNIQUE_CONFLICT_ACTION_REJECT,
				States: []ojsv1.JobState{
					ojsv1.JobState_JOB_STATE_AVAILABLE,
					ojsv1.JobState_JOB_STATE_ACTIVE,
				},
			},
			Ttl:               durationpb.New(5 * time.Minute),
			Tags:              []string{"critical", "grpc"},
			TraceId:           "trace-123",
			Meta:              meta,
			MaxAttempts:       9,
			VisibilityTimeout: durationpb.New(7 * time.Second),
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	job := response.Job
	if job.Queue != "grpc-options" || job.Priority != 8 || job.MaxAttempts != 4 {
		t.Fatalf("routing/retry options = %+v", job)
	}
	if job.Timeout.AsDuration() != 45*time.Second ||
		job.VisibilityTimeout.AsDuration() != 7*time.Second {
		t.Fatalf("duration options = timeout %v visibility %v", job.Timeout, job.VisibilityTimeout)
	}
	if job.ExpiresAt == nil || job.ExpiresAt.AsTime().Before(before.Add(4*time.Minute+50*time.Second)) {
		t.Fatalf("expires_at = %v", job.ExpiresAt)
	}
	if len(job.Tags) != 2 || job.TraceId != "trace-123" ||
		job.Meta.Fields["trace_id"].GetStringValue() != "trace-123" {
		t.Fatalf("metadata options = %+v", job)
	}
	if job.RetryPolicy == nil || job.RetryPolicy.OnExhaustion != "dead_letter" ||
		len(job.RetryPolicy.NonRetryableErrors) != 1 {
		t.Fatalf("retry policy = %+v", job.RetryPolicy)
	}
	if job.UniquePolicy == nil || len(job.UniquePolicy.ArgsKeys) != 1 ||
		len(job.UniquePolicy.MetaKeys) != 1 ||
		job.UniquePolicy.Period.AsDuration() != 10*time.Minute {
		t.Fatalf("unique policy = %+v", job.UniquePolicy)
	}

	read, err := live.client.GetJob(ctx, &ojsv1.GetJobRequest{JobId: job.Id})
	if err != nil {
		t.Fatal(err)
	}
	if read.Job.RetryPolicy.OnExhaustion != "dead_letter" ||
		read.Job.UniquePolicy.ArgsKeys[0] != "tenant" {
		t.Fatalf("persisted options = %+v", read.Job)
	}

	fetched, err := live.client.Fetch(ctx, &ojsv1.FetchRequest{
		Queues: []string{"grpc-options"}, Count: 1, WorkerId: "worker-options",
	})
	if err != nil || len(fetched.Jobs) != 1 {
		t.Fatalf("fetch = %+v, %v", fetched, err)
	}
	nacked, err := live.client.Nack(ctx, &ojsv1.NackRequest{
		JobId: fetched.Jobs[0].Id,
		Error: &ojsv1.JobError{Code: "fatal", Message: "do not retry"},
	})
	if err != nil {
		t.Fatal(err)
	}
	if nacked.State != ojsv1.JobState_JOB_STATE_DISCARDED {
		t.Fatalf("nack state = %v, want discarded", nacked.State)
	}
}

func TestGRPCBatchDefaultsMergeAndValidateAtomically(t *testing.T) {
	live := newLiveGRPCTestServer(t, false)
	ctx := context.Background()
	value, _ := structpb.NewValue("payload")
	defaultMeta, _ := structpb.NewStruct(map[string]any{"scope": "default"})
	response, err := live.client.EnqueueBatch(ctx, &ojsv1.EnqueueBatchRequest{
		DefaultOptions: &ojsv1.EnqueueOptions{
			Queue: "batch-default",
			Retry: &ojsv1.RetryPolicy{MaxAttempts: 5, OnExhaustion: "discard"},
			Tags:  []string{"default-tag"},
			Meta:  defaultMeta,
		},
		Jobs: []*ojsv1.BatchJobEntry{
			{Type: "grpc.batch.one", Args: []*structpb.Value{value}},
			{
				Type: "grpc.batch.two", Args: []*structpb.Value{value},
				Options: &ojsv1.EnqueueOptions{Queue: "batch-override", Priority: 9},
			},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	if response.Count != 2 || response.Jobs[0].Queue != "batch-default" ||
		response.Jobs[1].Queue != "batch-override" || response.Jobs[1].Priority != 9 {
		t.Fatalf("batch response = %+v", response)
	}
	for _, job := range response.Jobs {
		if job.RetryPolicy == nil || job.RetryPolicy.MaxAttempts != 5 ||
			len(job.Tags) != 1 || job.Meta.Fields["scope"].GetStringValue() != "default" {
			t.Fatalf("default options missing from %+v", job)
		}
	}

	_, err = live.client.EnqueueBatch(ctx, &ojsv1.EnqueueBatchRequest{
		Jobs: []*ojsv1.BatchJobEntry{
			{Type: "grpc.batch.valid", Args: []*structpb.Value{value}},
			{
				Type: "grpc.batch.invalid", Args: []*structpb.Value{value},
				Options: &ojsv1.EnqueueOptions{Timeout: durationpb.New(-time.Second)},
			},
		},
	})
	if status.Code(err) != codes.InvalidArgument {
		t.Fatalf("invalid later batch item code = %v", status.Code(err))
	}
	keys, err := live.backend.Client().Keys(ctx, "ojs:job:*").Result()
	if err != nil {
		t.Fatal(err)
	}
	if len(keys) != 2 {
		t.Fatalf("invalid batch created partial jobs: %v", keys)
	}
}

func TestGRPCFetchHeartbeatAndStreamFlowControl(t *testing.T) {
	live := newLiveGRPCTestServer(t, false)
	ctx := context.Background()
	for index := 0; index < 102; index++ {
		if _, err := live.client.Enqueue(ctx, &ojsv1.EnqueueRequest{
			Type: "grpc.flow",
			Args: []*structpb.Value{structpb.NewNumberValue(float64(index))},
			Options: &ojsv1.EnqueueOptions{
				Queue:             "grpc-flow",
				VisibilityTimeout: durationpb.New(2 * time.Second),
			},
		}); err != nil {
			t.Fatal(err)
		}
	}

	fetched, err := live.client.Fetch(ctx, &ojsv1.FetchRequest{
		Queues: []string{"grpc-flow"}, Count: 10_000, WorkerId: "bulk-worker",
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(fetched.Jobs) != maxFetchCount {
		t.Fatalf("excessive fetch returned %d, want %d", len(fetched.Jobs), maxFetchCount)
	}
	for _, job := range fetched.Jobs {
		_, _ = live.client.Ack(ctx, &ojsv1.AckRequest{JobId: job.Id})
	}

	streamCtx, cancelStream := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancelStream()
	stream, err := live.client.StreamJobs(streamCtx, &ojsv1.StreamJobsRequest{
		Queues: []string{"grpc-flow"}, WorkerId: "stream-worker", MaxConcurrent: 1,
	})
	if err != nil {
		t.Fatal(err)
	}
	first, err := stream.Recv()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := live.client.Ack(ctx, &ojsv1.AckRequest{JobId: first.Id}); err != nil {
		t.Fatal(err)
	}
	second, err := stream.Recv()
	if err != nil {
		t.Fatal(err)
	}
	cancelStream()
	waitForJobState(t, live, second.Id, "available")

	leaseJob, err := live.client.Enqueue(ctx, &ojsv1.EnqueueRequest{
		Type: "grpc.lease",
		Options: &ojsv1.EnqueueOptions{
			Queue:             "grpc-lease",
			VisibilityTimeout: durationpb.New(1500 * time.Millisecond),
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	leaseFetch, err := live.client.Fetch(ctx, &ojsv1.FetchRequest{
		Queues: []string{"grpc-lease"}, Count: 1, WorkerId: "lease-worker",
	})
	if err != nil || len(leaseFetch.Jobs) != 1 {
		t.Fatalf("lease fetch = %+v, %v", leaseFetch, err)
	}
	deadlineBefore, err := live.backend.Client().Get(ctx, "ojs:visibility:"+leaseJob.Job.Id).Int64()
	if err != nil {
		t.Fatal(err)
	}
	remaining := time.Until(time.UnixMilli(deadlineBefore))
	if remaining < time.Second || remaining > 2*time.Second {
		t.Fatalf("job-level visibility was overridden: remaining %v", remaining)
	}

	heartbeat, err := live.client.Heartbeat(ctx, &ojsv1.HeartbeatRequest{
		Id:           leaseJob.Job.Id,
		WorkerId:     "lease-worker",
		ExtendBy:     durationpb.New(3 * time.Second),
		CurrentState: ojsv1.WorkerState_WORKER_STATE_RUNNING,
	})
	if err != nil {
		t.Fatal(err)
	}
	storedDeadline, err := live.backend.Client().Get(ctx, "ojs:visibility:"+leaseJob.Job.Id).Int64()
	if err != nil {
		t.Fatal(err)
	}
	if heartbeat.NewDeadline == nil ||
		heartbeat.NewDeadline.AsTime().UnixMilli() != storedDeadline {
		t.Fatalf("heartbeat deadline = %v, stored=%d", heartbeat.NewDeadline, storedDeadline)
	}
	if _, err := live.client.Heartbeat(ctx, &ojsv1.HeartbeatRequest{
		Id: leaseJob.Job.Id, WorkerId: "lease-worker",
		ExtendBy: durationpb.New(0), CurrentState: ojsv1.WorkerState_WORKER_STATE_RUNNING,
	}); status.Code(err) != codes.InvalidArgument {
		t.Fatalf("zero heartbeat extension code = %v", status.Code(err))
	}
	if _, err := live.client.Heartbeat(ctx, &ojsv1.HeartbeatRequest{
		Id: leaseJob.Job.Id, WorkerId: "other-worker",
		ExtendBy: durationpb.New(time.Second), CurrentState: ojsv1.WorkerState_WORKER_STATE_RUNNING,
	}); status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("wrong-worker heartbeat code = %v", status.Code(err))
	}
}

func waitForJobState(t *testing.T, live *liveGRPCTestServer, jobID, want string) {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		job, err := live.backend.Info(context.Background(), jobID)
		if err == nil && job.State == want {
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	job, _ := live.backend.Info(context.Background(), jobID)
	t.Fatalf("job %s state = %v, want %s", jobID, job, want)
}

func TestClampMaxConcurrentUsesSafeLimit(t *testing.T) {
	if clampMaxConcurrent(0) != 1 || clampMaxConcurrent(101) != maxFetchCount {
		t.Fatalf("clamp results = %d/%d", clampMaxConcurrent(0), clampMaxConcurrent(101))
	}
}

func TestGRPCStreamCapacityFreesAfterNackAndExpiry(t *testing.T) {
	live := newLiveGRPCTestServer(t, false)
	ctx := context.Background()

	for _, jobType := range []string{"grpc.nack.first", "grpc.nack.second"} {
		if _, err := live.client.Enqueue(ctx, &ojsv1.EnqueueRequest{
			Type: jobType, Options: &ojsv1.EnqueueOptions{Queue: "grpc-nack-stream"},
		}); err != nil {
			t.Fatal(err)
		}
	}
	nackCtx, cancelNack := context.WithTimeout(context.Background(), 5*time.Second)
	stream, err := live.client.StreamJobs(nackCtx, &ojsv1.StreamJobsRequest{
		Queues: []string{"grpc-nack-stream"}, WorkerId: "nack-worker", MaxConcurrent: 1,
	})
	if err != nil {
		t.Fatal(err)
	}
	first, err := stream.Recv()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := live.client.Nack(ctx, &ojsv1.NackRequest{
		JobId: first.Id, Error: &ojsv1.JobError{Code: "retryable", Message: "retry"},
	}); err != nil {
		t.Fatal(err)
	}
	second, err := stream.Recv()
	if err != nil || second.Id == first.Id {
		t.Fatalf("stream after NACK delivered %+v, %v", second, err)
	}
	cancelNack()
	waitForJobState(t, live, second.Id, "available")

	for _, jobType := range []string{"grpc.expiry.first", "grpc.expiry.second"} {
		if _, err := live.client.Enqueue(ctx, &ojsv1.EnqueueRequest{
			Type: jobType,
			Options: &ojsv1.EnqueueOptions{
				Queue: "grpc-expiry-stream", VisibilityTimeout: durationpb.New(40 * time.Millisecond),
			},
		}); err != nil {
			t.Fatal(err)
		}
	}
	expiryCtx, cancelExpiry := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancelExpiry()
	expiryStream, err := live.client.StreamJobs(expiryCtx, &ojsv1.StreamJobsRequest{
		Queues: []string{"grpc-expiry-stream"}, WorkerId: "expiry-worker", MaxConcurrent: 1,
	})
	if err != nil {
		t.Fatal(err)
	}
	expired, err := expiryStream.Recv()
	if err != nil {
		t.Fatal(err)
	}
	time.Sleep(60 * time.Millisecond)
	if err := live.backend.RequeueStalled(ctx); err != nil {
		t.Fatal(err)
	}
	afterExpiry, err := expiryStream.Recv()
	if err != nil || afterExpiry.Id == expired.Id {
		t.Fatalf("stream after expiry delivered %+v, %v", afterExpiry, err)
	}
}

func TestProtoUniqueRejectsUnknownEnum(t *testing.T) {
	_, err := enqueueRequestToJob(&ojsv1.EnqueueRequest{
		Type: "grpc.invalid",
		Options: &ojsv1.EnqueueOptions{
			Unique: &ojsv1.UniquePolicy{OnConflict: ojsv1.UniqueConflictAction(99)},
		},
	})
	if err == nil {
		t.Fatal("unknown unique conflict enum was accepted")
	}
}
