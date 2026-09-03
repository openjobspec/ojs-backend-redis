package auth

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/url"

	"github.com/openjobspec/ojs-go-backend-common/core"
	"github.com/openjobspec/ojs-go-backend-common/httputil"
	commonmw "github.com/openjobspec/ojs-go-backend-common/middleware"
)

// Authenticator adapts the shared HTTP authentication middleware into one
// reusable authenticator for both HTTP and gRPC. In particular, an OIDC
// authenticator keeps one shared discovery/JWKS cache.
type Authenticator struct {
	handler http.Handler
}

type captureKey struct{}

type authCapture struct {
	ctx context.Context
}

// Failure preserves the HTTP authentication status and structured OJS error.
type Failure struct {
	Status int
	Error  *core.OJSError
}

// NewAPIKey constructs a static bearer-token authenticator.
func NewAPIKey(apiKey string) *Authenticator {
	return newAuthenticator(commonmw.KeyAuth(apiKey))
}

// NewOIDC constructs an OIDC/JWT authenticator.
func NewOIDC(issuer, audience string) *Authenticator {
	return newAuthenticator(commonmw.JWTAuth(commonmw.OIDCConfig{
		IssuerURL: issuer,
		Audience:  audience,
	}))
}

func newAuthenticator(middleware func(http.Handler) http.Handler) *Authenticator {
	next := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if capture, ok := r.Context().Value(captureKey{}).(*authCapture); ok {
			capture.ctx = r.Context()
		}
		w.WriteHeader(http.StatusNoContent)
	})
	return &Authenticator{handler: middleware(next)}
}

// Authenticate validates an Authorization value and returns the authenticated
// context produced by the configured shared middleware.
func (a *Authenticator) Authenticate(ctx context.Context, authorization string) (context.Context, *Failure) {
	if a == nil {
		return ctx, nil
	}

	capture := &authCapture{}
	req := &http.Request{
		Method: http.MethodGet,
		URL:    &url.URL{Path: "/"},
		Header: make(http.Header),
	}
	req.Header.Set("Authorization", authorization)
	req = req.WithContext(context.WithValue(ctx, captureKey{}, capture))

	recorder := &responseRecorder{header: make(http.Header)}
	a.handler.ServeHTTP(recorder, req)
	if capture.ctx != nil && recorder.status >= 200 && recorder.status < 300 {
		return capture.ctx, nil
	}

	failure := &Failure{Status: recorder.status}
	if failure.Status == 0 {
		failure.Status = http.StatusUnauthorized
	}
	var response httputil.ErrorResponse
	if err := json.Unmarshal(recorder.body.Bytes(), &response); err == nil {
		failure.Error = response.Error
	}
	if failure.Error == nil {
		failure.Error = &core.OJSError{
			Code:    "unauthorized",
			Message: "Authentication failed.",
		}
	}
	return nil, failure
}

// HTTPMiddleware applies this authenticator while preserving the existing HTTP
// skip-path and structured-error behavior.
func (a *Authenticator) HTTPMiddleware(skipPaths ...string) func(http.Handler) http.Handler {
	skip := make(map[string]struct{}, len(skipPaths))
	for _, path := range skipPaths {
		skip[path] = struct{}{}
	}

	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if _, ok := skip[r.URL.Path]; ok {
				next.ServeHTTP(w, r)
				return
			}
			authenticated, failure := a.Authenticate(r.Context(), r.Header.Get("Authorization"))
			if failure != nil {
				httputil.WriteError(w, failure.Status, failure.Error)
				return
			}
			next.ServeHTTP(w, r.WithContext(authenticated))
		})
	}
}

type responseRecorder struct {
	header http.Header
	body   bytes.Buffer
	status int
}

func (r *responseRecorder) Header() http.Header {
	return r.header
}

func (r *responseRecorder) WriteHeader(status int) {
	if r.status == 0 {
		r.status = status
	}
}

func (r *responseRecorder) Write(data []byte) (int, error) {
	if r.status == 0 {
		r.status = http.StatusOK
	}
	return r.body.Write(data)
}
