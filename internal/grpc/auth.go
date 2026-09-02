package grpc

import (
	"context"
	"encoding/json"
	"net/http"
	"strconv"

	"github.com/openjobspec/ojs-backend-redis/internal/auth"
	ojsv1 "github.com/openjobspec/ojs-proto/gen/go/ojs/v1"
	"google.golang.org/genproto/googleapis/rpc/errdetails"
	grpcgo "google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

var unauthenticatedGRPCMethods = map[string]struct{}{
	grpc_health_v1.Health_Check_FullMethodName:                       {},
	grpc_health_v1.Health_Watch_FullMethodName:                       {},
	ojsv1.OJSService_Health_FullMethodName:                           {},
	"/grpc.reflection.v1.ServerReflection/ServerReflectionInfo":      {},
	"/grpc.reflection.v1alpha.ServerReflection/ServerReflectionInfo": {},
}

// UnaryAuthInterceptor authenticates every unary RPC except health endpoints.
func UnaryAuthInterceptor(authenticator *auth.Authenticator) grpcgo.UnaryServerInterceptor {
	return func(
		ctx context.Context,
		req any,
		info *grpcgo.UnaryServerInfo,
		handler grpcgo.UnaryHandler,
	) (any, error) {
		if grpcMethodAllowsUnauthenticated(info.FullMethod) {
			return handler(ctx, req)
		}
		authenticated, err := authenticateGRPC(ctx, authenticator)
		if err != nil {
			return nil, err
		}
		return handler(authenticated, req)
	}
}

// StreamAuthInterceptor authenticates every streaming RPC except health and
// reflection endpoints.
func StreamAuthInterceptor(authenticator *auth.Authenticator) grpcgo.StreamServerInterceptor {
	return func(
		srv any,
		stream grpcgo.ServerStream,
		info *grpcgo.StreamServerInfo,
		handler grpcgo.StreamHandler,
	) error {
		if grpcMethodAllowsUnauthenticated(info.FullMethod) {
			return handler(srv, stream)
		}
		authenticated, err := authenticateGRPC(stream.Context(), authenticator)
		if err != nil {
			return err
		}
		return handler(srv, &authenticatedServerStream{
			ServerStream: stream,
			ctx:          authenticated,
		})
	}
}

func grpcMethodAllowsUnauthenticated(fullMethod string) bool {
	_, ok := unauthenticatedGRPCMethods[fullMethod]
	return ok
}

func authenticateGRPC(ctx context.Context, authenticator *auth.Authenticator) (context.Context, error) {
	if authenticator == nil {
		return ctx, nil
	}

	authorization := ""
	if md, ok := metadata.FromIncomingContext(ctx); ok {
		if values := md.Get("authorization"); len(values) > 0 {
			authorization = values[0]
		}
	}

	authenticated, failure := authenticator.Authenticate(ctx, authorization)
	if failure == nil {
		return authenticated, nil
	}
	if md, ok := metadata.FromIncomingContext(ctx); ok && failure.Error.RequestID == "" {
		if values := md.Get("x-request-id"); len(values) > 0 {
			failure.Error.RequestID = values[0]
		}
	}
	return nil, grpcAuthenticationError(failure)
}

func grpcAuthenticationError(failure *auth.Failure) error {
	code := codes.Unauthenticated
	reason := "UNAUTHENTICATED"
	if failure.Status == http.StatusForbidden {
		code = codes.PermissionDenied
		reason = "PERMISSION_DENIED"
	}

	st := status.New(code, failure.Error.Message)
	detailsJSON, err := json.Marshal(failure.Error.Details)
	if err != nil {
		detailsJSON = []byte(`{"_error":"non_json_details"}`)
	}
	withDetails, err := st.WithDetails(&errdetails.ErrorInfo{
		Reason: reason,
		Domain: "openjobspec.org",
		Metadata: map[string]string{
			"ojs_code":     failure.Error.Code,
			"ojs_type":     failure.Error.Type,
			"hint":         failure.Error.Hint,
			"docs_url":     failure.Error.DocsURL,
			"retryable":    strconv.FormatBool(failure.Error.Retryable),
			"request_id":   failure.Error.RequestID,
			"details_json": string(detailsJSON),
		},
	})
	if err != nil {
		return st.Err()
	}
	return withDetails.Err()
}

type authenticatedServerStream struct {
	grpcgo.ServerStream
	ctx context.Context
}

func (s *authenticatedServerStream) Context() context.Context {
	return s.ctx
}
