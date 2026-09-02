package redis

import (
	"bytes"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"regexp"
	"sort"
	"strconv"
	"sync"
	"time"

	"github.com/openjobspec/ojs-backend-redis/internal/core"
)

// Constants for magic numbers used across the backend.
const (
	// DefaultVisibilityTimeoutMs re-exports the core default for package-internal use.
	DefaultVisibilityTimeoutMs = core.DefaultVisibilityTimeoutMs
	// CronVisibilityTimeoutMs is the visibility timeout for cron-fired jobs (10 min).
	CronVisibilityTimeoutMs = 600000
	// PriorityScoreMultiplier separates priority bands in the sorted set score.
	PriorityScoreMultiplier = 1e15
	// CronLockTTL is the TTL for distributed cron leader election locks.
	CronLockTTL = 60 * time.Second
	// DefaultListLimit is the default page size for list endpoints.
	DefaultListLimit = 50
)

// computeScore creates a composite score for priority ordering.
// Higher priority jobs get lower scores (fetched first).
// Same priority jobs are FIFO by enqueue time.
// Priority range: -100 to 100.
func computeScore(priority *int, enqueueTime time.Time) float64 {
	p := 0
	if priority != nil {
		p = *priority
	}
	return float64(100-p)*PriorityScoreMultiplier + float64(enqueueTime.UnixMilli())
}

// computeScoreFromHash extracts priority from a Redis hash and computes the score.
// This eliminates the duplicated parse-priority-and-compute-score pattern.
func computeScoreFromHash(data map[string]string, now time.Time) float64 {
	if v, ok := data["priority"]; ok && v != "" {
		p, _ := strconv.Atoi(v)
		return computeScore(&p, now)
	}
	return computeScore(nil, now)
}

// computeFingerprint generates the canonical SHA256 fingerprint for unique job
// deduplication. Validation errors return an empty fingerprint; enqueue paths
// call canonicalFingerprint directly so they can report the error.
func computeFingerprint(job *core.Job) string {
	fingerprint, _ := canonicalFingerprint(job)
	return fingerprint
}

func canonicalFingerprint(job *core.Job) (string, error) {
	if job == nil || job.Unique == nil {
		return "", fmt.Errorf("unique policy is required")
	}

	dimensions, argsKeys, metaKeys := core.UniquePolicyParts(job.Unique)
	if len(dimensions) == 0 {
		dimensions = []string{"type"}
	}

	canonical := map[string]any{"type": job.Type}
	for _, dimension := range dimensions {
		switch dimension {
		case "type":
			// Type is always present, even when omitted by the caller.
		case "queue":
			canonical["queue"] = job.Queue
		case "args":
			args, err := decodeCanonicalJSON(job.Args, "args")
			if err != nil {
				return "", err
			}
			selected, err := selectUniqueArgs(args, argsKeys)
			if err != nil {
				return "", err
			}
			canonical["args"] = selected
		case "meta":
			meta, err := decodeCanonicalObject(job.Meta, "meta")
			if err != nil {
				return "", err
			}
			selected, err := selectUniqueObject(meta, metaKeys, "meta")
			if err != nil {
				return "", err
			}
			canonical["meta"] = selected
		default:
			return "", fmt.Errorf("unknown unique selector %q", dimension)
		}
	}

	encoded, err := json.Marshal(canonical)
	if err != nil {
		return "", fmt.Errorf("canonicalize unique fingerprint: %w", err)
	}
	sum := sha256.Sum256(encoded)
	return fmt.Sprintf("%x", sum[:]), nil
}

func decodeCanonicalJSON(raw json.RawMessage, field string) (any, error) {
	if len(raw) == 0 {
		return nil, fmt.Errorf("%s is required for unique fingerprinting", field)
	}
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.UseNumber()
	var value any
	if err := decoder.Decode(&value); err != nil {
		return nil, fmt.Errorf("decode unique %s: %w", field, err)
	}
	return value, nil
}

func decodeCanonicalObject(raw json.RawMessage, field string) (map[string]any, error) {
	value, err := decodeCanonicalJSON(raw, field)
	if err != nil {
		return nil, err
	}
	object, ok := value.(map[string]any)
	if !ok {
		return nil, fmt.Errorf("%s must be a JSON object for unique fingerprinting", field)
	}
	return object, nil
}

func selectUniqueArgs(value any, selectors []string) (any, error) {
	if len(selectors) == 0 {
		return value, nil
	}
	switch args := value.(type) {
	case map[string]any:
		return selectUniqueObject(args, selectors, "args")
	case []any:
		if len(args) == 1 {
			if object, ok := args[0].(map[string]any); ok {
				return selectUniqueObject(object, selectors, "args")
			}
		}
		selected := make(map[string]any, len(selectors))
		for _, selector := range selectors {
			index, err := strconv.Atoi(selector)
			if err != nil || index < 0 || index >= len(args) {
				return nil, fmt.Errorf("unique args selector %q does not exist", selector)
			}
			selected[selector] = args[index]
		}
		return selected, nil
	default:
		return nil, fmt.Errorf("args must be an array or object for unique selectors")
	}
}

func selectUniqueObject(object map[string]any, selectors []string, field string) (map[string]any, error) {
	selected := make(map[string]any, len(selectors))
	for _, selector := range selectors {
		value, ok := object[selector]
		if !ok {
			return nil, fmt.Errorf("unique %s selector %q does not exist", field, selector)
		}
		selected[selector] = value
	}
	return selected, nil
}

func validateUniquePolicy(job *core.Job) error {
	if job == nil || job.Unique == nil {
		return nil
	}

	dimensions, argsKeys, metaKeys := core.UniquePolicyParts(job.Unique)
	if err := validateUniqueDimensions(dimensions, argsKeys, metaKeys); err != nil {
		return err
	}
	if err := validateUniqueConflictStatesAndPeriod(job.Unique); err != nil {
		return err
	}
	if _, err := canonicalFingerprint(job); err != nil {
		return core.NewInvalidRequestError(
			err.Error(),
			map[string]any{"field": "options.unique"},
		)
	}
	return nil
}

func validateUniqueDimensions(dimensions, argsKeys, metaKeys []string) error {
	seen := make(map[string]struct{}, len(dimensions))
	for _, dimension := range dimensions {
		switch dimension {
		case "type", "queue", "args", "meta":
		default:
			return core.NewInvalidRequestError(
				fmt.Sprintf("Unknown unique selector %q.", dimension),
				map[string]any{"field": "options.unique.keys", "received": dimension},
			)
		}
		if _, duplicate := seen[dimension]; duplicate {
			return core.NewInvalidRequestError(
				fmt.Sprintf("Duplicate unique selector %q.", dimension),
				map[string]any{"field": "options.unique.keys", "received": dimension},
			)
		}
		seen[dimension] = struct{}{}
	}
	if len(argsKeys) > 0 {
		if _, ok := seen["args"]; !ok {
			return core.NewInvalidRequestError(
				"Unique args_keys require 'args' in keys.",
				map[string]any{"field": "options.unique.args_keys"},
			)
		}
	}
	if _, ok := seen["meta"]; ok && len(metaKeys) == 0 {
		return core.NewInvalidRequestError(
			"Unique meta_keys must be provided when 'meta' is in keys.",
			map[string]any{"field": "options.unique.meta_keys"},
		)
	}
	if len(metaKeys) > 0 {
		if _, ok := seen["meta"]; !ok {
			return core.NewInvalidRequestError(
				"Unique meta_keys require 'meta' in keys.",
				map[string]any{"field": "options.unique.meta_keys"},
			)
		}
	}
	return nil
}

func validateUniqueConflictStatesAndPeriod(unique *core.UniquePolicy) error {
	switch unique.OnConflict {
	case "", "reject", "ignore", "replace", "replace_except_schedule":
	default:
		return core.NewInvalidRequestError(
			fmt.Sprintf("Unknown unique conflict policy %q.", unique.OnConflict),
			map[string]any{"field": "options.unique.on_conflict", "received": unique.OnConflict},
		)
	}

	validStates := map[string]struct{}{
		core.StateScheduled: {}, core.StateAvailable: {}, core.StatePending: {},
		core.StateActive: {}, core.StateCompleted: {}, core.StateRetryable: {},
		core.StateCancelled: {}, core.StateDiscarded: {},
	}
	for _, state := range unique.States {
		if _, ok := validStates[state]; !ok {
			return core.NewInvalidRequestError(
				fmt.Sprintf("Unknown unique state %q.", state),
				map[string]any{"field": "options.unique.states", "received": state},
			)
		}
	}

	if unique.Period != "" {
		period, err := core.ParseISO8601Duration(unique.Period)
		if err != nil || period <= 0 {
			return core.NewInvalidRequestError(
				fmt.Sprintf("Invalid unique period %q.", unique.Period),
				map[string]any{"field": "options.unique.period", "received": unique.Period},
			)
		}
	}
	return nil
}

// regexCacheMaxSize is the maximum number of entries in the regex cache.
// When exceeded, the oldest half of entries are evicted.
const regexCacheMaxSize = 256

// regexCacheEntry holds a compiled regex (nil if the pattern was invalid).
type regexCacheEntry struct {
	re       *regexp.Regexp
	valid    bool
	accessID uint64
}

// regexCacheMu protects the regexCache map.
var regexCacheMu sync.Mutex

// regexCache maps full anchored patterns to their compiled regex.
var regexCache = make(map[string]*regexCacheEntry, regexCacheMaxSize)

// regexCacheAccessCounter is a monotonically increasing counter for LRU eviction.
var regexCacheAccessCounter uint64

// matchesPattern checks if s matches the given pattern (regex or exact match).
func matchesPattern(s, pattern string) bool {
	fullPattern := "^" + pattern + "$"

	regexCacheMu.Lock()
	entry, ok := regexCache[fullPattern]
	if ok {
		regexCacheAccessCounter++
		entry.accessID = regexCacheAccessCounter
		regexCacheMu.Unlock()
		if entry.valid {
			return entry.re.MatchString(s)
		}
		return s == pattern
	}

	// Compile and cache
	re, err := regexp.Compile(fullPattern)
	regexCacheAccessCounter++
	newEntry := &regexCacheEntry{
		re:       re,
		valid:    err == nil,
		accessID: regexCacheAccessCounter,
	}
	regexCache[fullPattern] = newEntry

	// Evict oldest half if cache is full
	if len(regexCache) > regexCacheMaxSize {
		evictRegexCache()
	}
	regexCacheMu.Unlock()

	if err != nil {
		return s == pattern
	}
	return re.MatchString(s)
}

// evictRegexCache removes the oldest half of entries by accessID.
// Must be called with regexCacheMu held.
func evictRegexCache() {
	// Find the median accessID
	ids := make([]uint64, 0, len(regexCache))
	for _, e := range regexCache {
		ids = append(ids, e.accessID)
	}
	sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })
	median := ids[len(ids)/2]

	for k, e := range regexCache {
		if e.accessID < median {
			delete(regexCache, k)
		}
	}
}

// workflowJobToJob builds a core.Job from a WorkflowJobRequest with retry policy resolution.
func workflowJobToJob(step core.WorkflowJobRequest, workflowID string, stepIdx int) *core.Job {
	queue := "default"
	if step.Options != nil && step.Options.Queue != "" {
		queue = step.Options.Queue
	}

	job := &core.Job{
		Type:         step.Type,
		Args:         step.Args,
		Queue:        queue,
		WorkflowID:   workflowID,
		WorkflowStep: stepIdx,
	}

	if step.Options != nil && step.Options.RetryPolicy != nil {
		job.Retry = step.Options.RetryPolicy
		job.MaxAttempts = &step.Options.RetryPolicy.MaxAttempts
	} else if step.Options != nil && step.Options.Retry != nil {
		job.Retry = step.Options.Retry
		job.MaxAttempts = &step.Options.Retry.MaxAttempts
	}

	return job
}
