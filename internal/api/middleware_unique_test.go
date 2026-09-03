package api

import (
	"bytes"
	"encoding/json"
	"testing"

	"github.com/openjobspec/ojs-backend-redis/internal/core"
)

func TestRewriteUniqueSelectorsPreservesNumbersAndSelectors(t *testing.T) {
	const body = `{
		"type":"unique.http",
		"args":[{"tenant":"acme","large":9007199254740993}],
		"options":{"unique":{
			"keys":["args","meta"],
			"args_keys":["tenant"],
			"meta_keys":["tenant"]
		}},
		"meta":{"tenant":"acme"}
	}`
	rewritten, err := rewriteUniqueSelectors([]byte(body), false)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Contains(rewritten, []byte("9007199254740993")) {
		t.Fatalf("large JSON integer changed during rewrite: %s", rewritten)
	}

	request, err := core.ParseEnqueueRequest(rewritten)
	if err != nil {
		t.Fatal(err)
	}
	job := RequestToJob(request)
	dimensions, argsKeys, metaKeys := core.UniquePolicyParts(job.Unique)
	if !equalStrings(dimensions, []string{"args", "meta"}) ||
		!equalStrings(argsKeys, []string{"tenant"}) ||
		!equalStrings(metaKeys, []string{"tenant"}) {
		t.Fatalf("unique parts = %v/%v/%v", dimensions, argsKeys, metaKeys)
	}
}

func TestRewriteUniqueSelectorsRejectsNonStringSelectors(t *testing.T) {
	body, _ := json.Marshal(map[string]any{
		"type": "unique.invalid",
		"args": []any{},
		"options": map[string]any{
			"unique": map[string]any{
				"keys":      []any{"args"},
				"args_keys": []any{1},
			},
		},
	})
	if _, err := rewriteUniqueSelectors(body, false); err == nil {
		t.Fatal("non-string args_keys was accepted")
	}
}

func equalStrings(left, right []string) bool {
	if len(left) != len(right) {
		return false
	}
	for index := range left {
		if left[index] != right[index] {
			return false
		}
	}
	return true
}
