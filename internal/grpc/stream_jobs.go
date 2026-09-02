package grpc

import (
	"context"
	"time"

	"github.com/openjobspec/ojs-backend-redis/internal/core"
	ojsv1 "github.com/openjobspec/ojs-proto/gen/go/ojs/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

const (
	streamPollInterval   = 50 * time.Millisecond
	streamCleanupTimeout = 5 * time.Second
	defaultMaxConcurrent = 1
)

func clampMaxConcurrent(requested int32) int {
	switch {
	case requested <= 0:
		return defaultMaxConcurrent
	case requested > maxFetchCount:
		return maxFetchCount
	default:
		return int(requested)
	}
}

func (s *Server) StreamJobs(req *ojsv1.StreamJobsRequest, stream ojsv1.OJSService_StreamJobsServer) error {
	if req == nil {
		return status.Error(codes.InvalidArgument, "stream jobs request is required")
	}
	if len(req.Queues) == 0 {
		return status.Error(codes.InvalidArgument, "at least one queue is required")
	}
	if req.WorkerId == "" {
		return status.Error(codes.InvalidArgument, "worker_id is required")
	}

	ctx := stream.Context()
	outstanding := make(map[string]struct{}, clampMaxConcurrent(req.MaxConcurrent))
	defer s.requeueStreamOutstanding(outstanding)

	ticker := time.NewTicker(streamPollInterval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return nil
		case <-ticker.C:
			s.reconcileStreamOutstanding(ctx, req.WorkerId, outstanding)
			for len(outstanding) < clampMaxConcurrent(req.MaxConcurrent) {
				jobs, err := s.backend.Fetch(ctx, req.Queues, 1, req.WorkerId, 0)
				if err != nil || len(jobs) == 0 {
					break
				}
				job := jobs[0]
				if ctx.Err() != nil {
					s.requeueFetchedJob(job.ID)
					return nil
				}
				if err := stream.Send(jobToProto(job)); err != nil {
					// Delivery of this one job is ambiguous. Leave its lease to
					// visibility recovery rather than risk double delivery.
					return err
				}
				outstanding[job.ID] = struct{}{}
			}
		}
	}
}

func (s *Server) reconcileStreamOutstanding(
	ctx context.Context,
	workerID string,
	outstanding map[string]struct{},
) {
	for jobID := range outstanding {
		job, err := s.backend.Info(ctx, jobID)
		if err != nil {
			if isNotFound(err.Error()) {
				delete(outstanding, jobID)
			}
			continue
		}
		if job.State != core.StateActive || job.WorkerID != "" && job.WorkerID != workerID {
			delete(outstanding, jobID)
		}
	}
}

func (s *Server) requeueStreamOutstanding(outstanding map[string]struct{}) {
	if len(outstanding) == 0 {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), streamCleanupTimeout)
	defer cancel()
	for jobID := range outstanding {
		if ctx.Err() != nil {
			return
		}
		_, _ = s.backend.Nack(ctx, jobID, nil, true)
	}
}

func (s *Server) requeueFetchedJob(jobID string) {
	ctx, cancel := context.WithTimeout(context.Background(), streamCleanupTimeout)
	defer cancel()
	_, _ = s.backend.Nack(ctx, jobID, nil, true)
}
