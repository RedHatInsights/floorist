package controller

import (
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"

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
	sched, err := allocateSchedule("", used)
	if err != nil {
		t.Fatalf("allocateSchedule: %v", err)
	}
	if sched != "10 0 * * *" {
		t.Errorf("allocateSchedule got %q want 10 0 * * *", sched)
	}
}

func TestAllocateScheduleKeepsExisting(t *testing.T) {
	sched, err := allocateSchedule("35 7 * * *", map[string]bool{"35 7": true})
	if err != nil {
		t.Fatalf("allocateSchedule: %v", err)
	}
	if sched != "35 7 * * *" {
		t.Fatalf("allocateSchedule() = %q, want the recorded slot", sched)
	}
}

func TestAllocateScheduleExhausted(t *testing.T) {
	used := map[string]bool{}
	for _, slot := range availableSlots(scheduleStep) {
		used[slot] = true
	}
	sched, err := allocateSchedule("", used)
	if err == nil {
		t.Fatalf("allocateSchedule() = %q, want an error when no slot is free", sched)
	}
	if sched != "" {
		t.Fatalf("allocateSchedule() = %q, want an empty schedule on error", sched)
	}
}

func TestConfigMapYAMLWeEscapesMultilineSQL(t *testing.T) {
	sql := "SELECT * FROM\n  hosts\nWHERE org_id = '123'\n  AND display_name LIKE '%test: value%'"
	yamlQueries, err := renderFloorplan([]metricsv1alpha1.FlooristQuery{{Prefix: "insights/test", Query: sql}})
	if err != nil {
		t.Fatalf("renderFloorplan: %v", err)
	}
	var back []map[string]any
	if err := yaml.Unmarshal([]byte(yamlQueries), &back); err != nil {
		t.Fatalf("yaml round-trip failed: %v, yaml=%q", err, yamlQueries)
	}
	if back[0]["query"] != sql {
		t.Fatalf("query round-trip mismatch got %q want %q", back[0]["query"], sql)
	}
	if !strings.Contains(yamlQueries, "SELECT") {
		t.Error("yaml should contain SELECT")
	}
	// A raw newline after "query: " would make the ConfigMap entry invalid YAML.
	if strings.Contains(yamlQueries, "query: SELECT * FROM\n  hosts") {
		t.Error("multiline SQL must be escaped by the YAML marshaller")
	}
}

func TestRenderFloorplanKeepsChunksize(t *testing.T) {
	chunksize := int64(5000)
	out, err := renderFloorplan([]metricsv1alpha1.FlooristQuery{{Prefix: "p", Query: "q", Chunksize: &chunksize}})
	if err != nil {
		t.Fatalf("renderFloorplan: %v", err)
	}
	if !strings.Contains(out, "chunksize: 5000") {
		t.Fatalf("chunksize missing from %q", out)
	}
	out, err = renderFloorplan([]metricsv1alpha1.FlooristQuery{{Prefix: "p", Query: "q"}})
	if err != nil {
		t.Fatalf("renderFloorplan: %v", err)
	}
	if strings.Contains(out, "chunksize") {
		t.Fatalf("an unset chunksize must be omitted, got %q", out)
	}
}

func TestSplitSchedule(t *testing.T) {
	parts := splitSchedule("5 3 * * *")
	if len(parts) != 5 || parts[0] != "5" || parts[1] != "3" {
		t.Errorf("splitSchedule %v", parts)
	}
	if _, ok := slotOf("garbage"); ok {
		t.Error("slotOf accepted a schedule with a single field")
	}
	if slot, ok := slotOf("5 3 * * *"); !ok || slot != "5 3" {
		t.Errorf("slotOf = %q/%v", slot, ok)
	}
}

func TestValidateQueries(t *testing.T) {
	chunksize := int64(10)
	negative := int64(-1)
	tests := []struct {
		name    string
		queries []metricsv1alpha1.FlooristQuery
		wantErr bool
	}{
		{"empty list", nil, false},
		{"valid", []metricsv1alpha1.FlooristQuery{{Prefix: "p", Query: "q", Chunksize: &chunksize}}, false},
		{"empty prefix", []metricsv1alpha1.FlooristQuery{{Query: "q"}}, true},
		{"empty query", []metricsv1alpha1.FlooristQuery{{Prefix: "p"}}, true},
		{"negative chunksize", []metricsv1alpha1.FlooristQuery{{Prefix: "p", Query: "q", Chunksize: &negative}}, true},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			err := validateQueries(tc.queries)
			if (err != nil) != tc.wantErr {
				t.Fatalf("validateQueries() = %v, wantErr %v", err, tc.wantErr)
			}
		})
	}
}

func TestFlooristImage(t *testing.T) {
	tests := []struct {
		name string
		img  string
		tag  string
		want string
	}{
		{"defaults", "", "", defaultFlooristImage + ":latest"},
		{"explicit tag", "registry/repo", "v1", "registry/repo:v1"},
		{"image already tagged", "registry/repo:v2", "v1", "registry/repo:v2"},
		{"registry with port keeps the tag", "registry.example.com:5000/floorist", "v1", "registry.example.com:5000/floorist:v1"},
		{"registry with port and tag", "registry.example.com:5000/floorist:v2", "v1", "registry.example.com:5000/floorist:v2"},
		{"digest is not a tag", "registry/repo", "", "registry/repo:latest"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Setenv("FLOORIST_IMAGE", tc.img)
			t.Setenv("FLOORIST_IMAGE_TAG", tc.tag)
			if got := flooristImage(); got != tc.want {
				t.Fatalf("flooristImage() = %q, want %q", got, tc.want)
			}
		})
	}
}

func TestMergeResourcesDefaults(t *testing.T) {
	want := corev1.ResourceRequirements{
		Requests: corev1.ResourceList{
			corev1.ResourceCPU:    resource.MustParse("50m"),
			corev1.ResourceMemory: resource.MustParse("250Mi"),
		},
		Limits: corev1.ResourceList{
			corev1.ResourceCPU:    resource.MustParse("100m"),
			corev1.ResourceMemory: resource.MustParse("500Mi"),
		},
	}
	got := mergeResources(nil)
	assertResources(t, got, want)
}

func TestMergeResourcesPerKey(t *testing.T) {
	got := mergeResources(&corev1.ResourceRequirements{
		Limits: corev1.ResourceList{corev1.ResourceMemory: resource.MustParse("2Gi")},
	})
	want := corev1.ResourceRequirements{
		Requests: corev1.ResourceList{
			corev1.ResourceCPU:    resource.MustParse("50m"),
			corev1.ResourceMemory: resource.MustParse("250Mi"),
		},
		Limits: corev1.ResourceList{
			corev1.ResourceCPU:    resource.MustParse("100m"),
			corev1.ResourceMemory: resource.MustParse("2Gi"),
		},
	}
	assertResources(t, got, want)
}

func assertResources(t *testing.T, got, want corev1.ResourceRequirements) {
	t.Helper()
	for name, q := range want.Requests {
		if g := got.Requests[name]; g.Cmp(q) != 0 {
			t.Fatalf("request %s = %s, want %s", name, g.String(), q.String())
		}
	}
	if len(got.Requests) != len(want.Requests) {
		t.Fatalf("requests = %v, want %v", got.Requests, want.Requests)
	}
	for name, q := range want.Limits {
		if g := got.Limits[name]; g.Cmp(q) != 0 {
			t.Fatalf("limit %s = %s, want %s", name, g.String(), q.String())
		}
	}
	if len(got.Limits) != len(want.Limits) {
		t.Fatalf("limits = %v, want %v", got.Limits, want.Limits)
	}
}

func TestMergeMapsKeepsForeignKeys(t *testing.T) {
	got := mergeMaps(map[string]string{"cost-center": "x"}, map[string]string{"app": "a"})
	if got["cost-center"] != "x" || got["app"] != "a" {
		t.Fatalf("mergeMaps() = %v, want both keys", got)
	}
	// The managed key wins over a stale value.
	got = mergeMaps(map[string]string{"app": "stale"}, map[string]string{"app": "fresh"})
	if got["app"] != "fresh" {
		t.Fatalf("mergeMaps() = %v, want the managed value", got)
	}
	if got := mergeMaps(nil, map[string]string{"a": "b"}); got["a"] != "b" {
		t.Fatalf("mergeMaps(nil, ...) = %v", got)
	}
}

func TestOlderFloorPlan(t *testing.T) {
	t0 := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	older := &metricsv1alpha1.FloorPlan{ObjectMeta: metav1.ObjectMeta{
		Name: "a", UID: types.UID("a"), CreationTimestamp: metav1.NewTime(t0),
	}}
	newer := &metricsv1alpha1.FloorPlan{ObjectMeta: metav1.ObjectMeta{
		Name: "b", UID: types.UID("b"), CreationTimestamp: metav1.NewTime(t0.Add(time.Second)),
	}}
	if !olderFloorPlan(older, newer) {
		t.Fatal("the older FloorPlan must win")
	}
	if olderFloorPlan(newer, older) {
		t.Fatal("the newer FloorPlan must not win")
	}
	tie := &metricsv1alpha1.FloorPlan{ObjectMeta: metav1.ObjectMeta{
		Name: "c", UID: types.UID("c"), CreationTimestamp: metav1.NewTime(t0),
	}}
	if !olderFloorPlan(older, tie) || olderFloorPlan(tie, older) {
		t.Fatal("ties must be broken by UID")
	}
}
