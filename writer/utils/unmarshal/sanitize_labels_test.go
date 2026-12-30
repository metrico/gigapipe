package unmarshal

import (
	"strings"
	"testing"
)

func TestSanitizeLabels_LongValuesKeptDistinct(t *testing.T) {
	base := strings.Repeat("a", 100)
	a := sanitizeLabels([][]string{{"img", base + "@sha256:1"}})
	b := sanitizeLabels([][]string{{"img", base + "@sha256:2"}})
	if a[0][1] == b[0][1] {
		t.Fatalf("distinct values collapsed to %q", a[0][1])
	}
}

func TestSanitizeLabels_LongValueRoundTrips(t *testing.T) {
	long := strings.Repeat("ж", 60) + "-tail"
	got := sanitizeLabels([][]string{{"k8s.pod-name", long}})
	if got[0][0] != "k8s_pod_name" {
		t.Errorf("name = %q, want %q", got[0][0], "k8s_pod_name")
	}
	if got[0][1] != long {
		t.Errorf("value changed: got %q, want %q", got[0][1], long)
	}
}
