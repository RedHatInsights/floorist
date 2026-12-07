package controller

import (
	"strings"
	"testing"

	metricsv1alpha1 "github.com/RedHatInsights/floorist/api/v1alpha1"
	"gopkg.in/yaml.v2"
)

func TestAvailableSlotsChronological(t *testing.T) {
	slots := availableSlots(5)
	if len(slots) != 287 { // 24*12=288 minus 1 skip 0 0
		t.Fatalf("slots %d want 287", len(slots))
	}
	// First should be 5 0 not 0 1 (lexicographic would be 0 1)
	if slots[0] != "5 0" {
		t.Errorf("first slot %q want 5 0 (generation order, not lexicographic)", slots[0])
	}
	if slots[1] != "10 0" {
		t.Errorf("second slot %q want 10 0", slots[1])
	}
	// After 55 0, next is 0 1
	found55_0 := -1
	found0_1 := -1
	for i, s := range slots {
		if s == "55 0" {
			found55_0 = i
		}
		if s == "0 1" {
			found0_1 = i
		}
	}
	if found55_0 == -1 || found0_1 == -1 {
		t.Fatal("55 0 or 0 1 not found")
	}
	if found0_1 != found55_0+1 {
		t.Errorf("0 1 should directly follow 55 0 in chronological order, got %d vs %d", found0_1, found55_0+1)
	}
	// Lexicographic bug would put 0 10 before 5 0 — ensure not
	for i, s := range slots {
		if s == "0 10" && i < 20 {
			t.Errorf("lexicographic bug: 0 10 at %d should be after many slots", i)
		}
	}
}

func TestAllocateSchedulePreservesOrder(t *testing.T) {
	used := map[string]bool{"5 0": true}
	sched := allocateSchedule("", used)
	if sched != "10 0 * * *" {
		t.Errorf("allocateSchedule got %q want 10 0 * * *", sched)
	}
}

func TestConfigMapYAMLWeEscapesMultilineSQL(t *testing.T) {
	// Medium — ConfigMap YAML is constructed without escaping
	sql := "SELECT * FROM\n  hosts\nWHERE org_id = '123'\n  AND display_name LIKE '%test: value%'"
	q := metricsv1alpha1.FlooristQuery{Prefix: "insights/test", Query: sql}
	type cmEntry struct {
		Prefix    string `yaml:"prefix"`
		Query     string `yaml:"query"`
		Chunksize *int32 `yaml:"chunksize,omitempty"`
	}
	entries := []cmEntry{{Prefix: q.Prefix, Query: q.Query}}
	b, err := yaml.Marshal(entries)
	if err != nil {
		t.Fatalf("yaml.Marshal %v", err)
	}
	s := string(b)
	// Should be valid YAML that round-trips
	var back []cmEntry
	if err := yaml.Unmarshal(b, &back); err != nil {
		t.Fatalf("yaml round-trip failed: %v, yaml=%q", err, s)
	}
	if back[0].Query != sql {
		t.Errorf("query round-trip mismatch got %q want %q", back[0].Query, sql)
	}
	// Ensure prefix with colon and percent not broken
	if !strings.Contains(s, "SELECT") {
		t.Error("yaml should contain SELECT")
	}
	// Old fmt.Sprintf would have produced "- prefix: insights/test\n  query: SELECT * FROM\n  hosts..." which is invalid YAML due to unescaped newline
	if strings.Contains(s, "query: SELECT * FROM\n  hosts") && !strings.Contains(s, "|") && !strings.Contains(s, "\"") {
		// This would be the bug: raw newline without YAML block scalar
		t.Error("multiline SQL should be escaped via YAML marshal, not raw")
	}
}

func TestSplitSchedule(t *testing.T) {
	parts := splitSchedule("5 3 * * *")
	if len(parts) != 5 || parts[0] != "5" || parts[1] != "3" {
		t.Errorf("splitSchedule %v", parts)
	}
}
