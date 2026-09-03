package main

import (
	"context"
	"time"
)

type gracefulStopper interface {
	GracefulStop()
	Stop()
}

type httpShutdowner interface {
	Shutdown(context.Context) error
}

type shutdownCoordinator struct {
	grpcSrv  gracefulStopper
	httpSrv  httpShutdowner
	deadline time.Duration
}

// shutdown drains gRPC and HTTP concurrently under one deadline. An idle or
// stuck stream cannot prevent the HTTP server and backend from shutting down.
func (c *shutdownCoordinator) shutdown(ctx context.Context) error {
	deadlineCtx, cancel := context.WithTimeout(ctx, c.deadline)
	defer cancel()

	grpcDone := make(chan struct{})
	go func() {
		defer close(grpcDone)
		c.grpcSrv.GracefulStop()
	}()

	httpErr := c.httpSrv.Shutdown(deadlineCtx)

	select {
	case <-grpcDone:
	case <-deadlineCtx.Done():
		select {
		case <-grpcDone:
		default:
			c.grpcSrv.Stop()
			<-grpcDone
		}
	}
	return httpErr
}
