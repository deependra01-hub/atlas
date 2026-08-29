package workflow

import "testing"

func TestParseDefinitionValidatesParallelWorkflow(t *testing.T) {
	input := []byte(`{
		"name": "video-processing",
		"version": 1,
		"tasks": [
			{"id": "validate", "type": "validate-file"},
			{"id": "transcode", "type": "transcode-video", "depends_on": ["validate"]},
			{"id": "thumbnail", "type": "generate-thumbnail", "depends_on": ["transcode"]},
			{"id": "analysis", "type": "ai-analysis", "depends_on": ["transcode"]},
			{"id": "store", "type": "store-result", "depends_on": ["analysis", "thumbnail"]}
		]
	}`)

	def, err := ParseDefinition(input)
	if err != nil {
		t.Fatalf("ParseDefinition() returned error: %v", err)
	}
	if def.Name != "video-processing" {
		t.Fatalf("unexpected definition name: %s", def.Name)
	}
	if len(def.Tasks) != 5 {
		t.Fatalf("unexpected task count: %d", len(def.Tasks))
	}
}

func TestParseDefinitionRejectsDuplicateTaskIDs(t *testing.T) {
	input := []byte(`{
		"name": "dup",
		"version": 1,
		"tasks": [
			{"id": "a", "type": "noop"},
			{"id": "a", "type": "noop"}
		]
	}`)

	if _, err := ParseDefinition(input); err == nil {
		t.Fatal("expected duplicate id error")
	}
}

func TestParseDefinitionRejectsMissingDependency(t *testing.T) {
	input := []byte(`{
		"name": "missing-dep",
		"version": 1,
		"tasks": [
			{"id": "a", "type": "noop"},
			{"id": "b", "type": "noop", "depends_on": ["missing"]}
		]
	}`)

	if _, err := ParseDefinition(input); err == nil {
		t.Fatal("expected missing dependency error")
	}
}

func TestParseDefinitionRejectsCycle(t *testing.T) {
	input := []byte(`{
		"name": "cycle",
		"version": 1,
		"tasks": [
			{"id": "a", "type": "noop", "depends_on": ["b"]},
			{"id": "b", "type": "noop", "depends_on": ["a"]}
		]
	}`)

	if _, err := ParseDefinition(input); err == nil {
		t.Fatal("expected cycle error")
	}
}

func TestParseDefinitionRejectsSelfDependency(t *testing.T) {
	input := []byte(`{
		"name": "self",
		"version": 1,
		"tasks": [
			{"id": "a", "type": "noop", "depends_on": ["a"]}
		]
	}`)

	if _, err := ParseDefinition(input); err == nil {
		t.Fatal("expected self dependency error")
	}
}

func TestParseDefinitionRejectsMalformedRetryPolicy(t *testing.T) {
	input := []byte(`{
		"name": "policy",
		"version": 1,
		"tasks": [
			{"id": "a", "type": "noop", "retry_policy": {"max_attempts": 0, "strategy": "exponential"}}
		]
	}`)

	if _, err := ParseDefinition(input); err == nil {
		t.Fatal("expected malformed retry policy error")
	}
}

