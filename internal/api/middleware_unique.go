package api

import (
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"net/http"

	"github.com/openjobspec/ojs-backend-redis/internal/core"
)

// EncodeUniqueSelectors preserves args_keys/meta_keys through the shared HTTP
// request model, whose UniquePolicy currently exposes only keys/period/states.
// The backend decodes these internal key entries before fingerprinting.
func EncodeUniqueSelectors(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost ||
			r.URL.Path != "/ojs/v1/jobs" && r.URL.Path != "/ojs/v1/jobs/batch" {
			next.ServeHTTP(w, r)
			return
		}

		body, err := io.ReadAll(r.Body)
		if err != nil {
			WriteError(w, http.StatusRequestEntityTooLarge,
				core.NewInvalidRequestError("Request body too large.", nil))
			return
		}
		rewritten, err := rewriteUniqueSelectors(body, r.URL.Path == "/ojs/v1/jobs/batch")
		if err != nil {
			var ojsErr *core.OJSError
			if errors.As(err, &ojsErr) {
				WriteOJSError(w, ojsErr)
			} else {
				WriteOJSError(w, core.NewInvalidRequestError(err.Error(), map[string]any{
					"field": "options.unique",
				}))
			}
			return
		}
		r.Body = io.NopCloser(bytes.NewReader(rewritten))
		r.ContentLength = int64(len(rewritten))
		next.ServeHTTP(w, r)
	})
}

func rewriteUniqueSelectors(body []byte, batch bool) ([]byte, error) {
	var request map[string]any
	decoder := json.NewDecoder(bytes.NewReader(body))
	decoder.UseNumber()
	if err := decoder.Decode(&request); err != nil {
		// Preserve the original body so the regular handler emits its stable
		// invalid-payload response.
		return body, nil
	}
	if batch {
		if defaults, ok := request["default_options"].(map[string]any); ok {
			if err := rewriteOptionsUnique(defaults); err != nil {
				return nil, err
			}
		}
		if jobs, ok := request["jobs"].([]any); ok {
			for _, rawJob := range jobs {
				if job, ok := rawJob.(map[string]any); ok {
					if options, ok := job["options"].(map[string]any); ok {
						if err := rewriteOptionsUnique(options); err != nil {
							return nil, err
						}
					}
				}
			}
		}
	} else if options, ok := request["options"].(map[string]any); ok {
		if err := rewriteOptionsUnique(options); err != nil {
			return nil, err
		}
	}
	return json.Marshal(request)
}

func rewriteOptionsUnique(options map[string]any) error {
	unique, ok := options["unique"].(map[string]any)
	if !ok {
		return nil
	}
	dimensions, err := stringSlice(unique["keys"], "keys")
	if err != nil {
		return err
	}
	argsKeys, err := stringSlice(unique["args_keys"], "args_keys")
	if err != nil {
		return err
	}
	metaKeys, err := stringSlice(unique["meta_keys"], "meta_keys")
	if err != nil {
		return err
	}
	policy := &core.UniquePolicy{Keys: dimensions}
	core.SetUniqueSelectors(policy, argsKeys, metaKeys)
	unique["keys"] = policy.Keys
	delete(unique, "args_keys")
	delete(unique, "meta_keys")
	return nil
}

func stringSlice(value any, field string) ([]string, error) {
	if value == nil {
		return nil, nil
	}
	values, ok := value.([]any)
	if !ok {
		return nil, core.NewInvalidRequestError(
			"Unique "+field+" must be an array of strings.",
			map[string]any{"field": "options.unique." + field},
		)
	}
	result := make([]string, 0, len(values))
	for _, raw := range values {
		item, ok := raw.(string)
		if !ok || item == "" {
			return nil, core.NewInvalidRequestError(
				"Unique "+field+" must contain non-empty strings.",
				map[string]any{"field": "options.unique." + field},
			)
		}
		result = append(result, item)
	}
	return result, nil
}
