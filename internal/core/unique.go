package core

import (
	"context"
	"strings"
)

const (
	uniqueArgsKeyPrefix = "@ojs:args_key:"
	uniqueMetaKeyPrefix = "@ojs:meta_key:"
)

// SetUniqueSelectors stores selector fields in the shared UniquePolicy without
// changing its public schema. The shared dependency does not yet expose
// args_keys/meta_keys, so Redis keeps them as filtered internal key entries and
// removes them again when projecting onto HTTP/protobuf representations.
func SetUniqueSelectors(policy *UniquePolicy, argsKeys, metaKeys []string) {
	if policy == nil {
		return
	}
	dimensions, _, _ := UniquePolicyParts(policy)
	policy.Keys = append([]string(nil), dimensions...)
	for _, key := range argsKeys {
		policy.Keys = append(policy.Keys, uniqueArgsKeyPrefix+key)
	}
	for _, key := range metaKeys {
		policy.Keys = append(policy.Keys, uniqueMetaKeyPrefix+key)
	}
}

// UniquePolicyParts separates public dimensions from internally encoded
// args_keys and meta_keys.
func UniquePolicyParts(policy *UniquePolicy) (dimensions, argsKeys, metaKeys []string) {
	if policy == nil {
		return nil, nil, nil
	}
	for _, key := range policy.Keys {
		switch {
		case strings.HasPrefix(key, uniqueArgsKeyPrefix):
			argsKeys = append(argsKeys, strings.TrimPrefix(key, uniqueArgsKeyPrefix))
		case strings.HasPrefix(key, uniqueMetaKeyPrefix):
			metaKeys = append(metaKeys, strings.TrimPrefix(key, uniqueMetaKeyPrefix))
		default:
			dimensions = append(dimensions, key)
		}
	}
	return dimensions, argsKeys, metaKeys
}

// JobLeaseHeartbeat is the exact result of extending one active job lease.
type JobLeaseHeartbeat struct {
	Deadline string
}

// JobLeaseHeartbeater is an optional backend capability used by the gRPC
// per-job Heartbeat RPC.
type JobLeaseHeartbeater interface {
	HeartbeatJob(ctx context.Context, jobID, workerID string, extendByMs int) (*JobLeaseHeartbeat, error)
}
