package collector

import "testing"

func TestPatternMatch(t *testing.T) {
	cases := []struct {
		pattern, value string
		want           bool
	}{
		{"kube-system", "kube-system", true},
		{"kube-*", "kube-system", true},
		{"kube-*", "default", false},
		{"*-connector", "uptriva-k8s-connector", true},
		{"exact", "exactly", false},
		{"", "anything", false},
	}
	for _, c := range cases {
		if got := patternMatch(c.pattern, c.value); got != c.want {
			t.Errorf("patternMatch(%q, %q) = %v, want %v", c.pattern, c.value, got, c.want)
		}
	}
}

func TestStreamExcluded(t *testing.T) {
	filter := NewLogFilter([]string{"kube-system"}, []string{"secret-*"}, []string{"sidecar"}, nil)
	if !filter.streamExcluded("kube-system", "other", "other") {
		t.Error("namespace exclusion failed")
	}
	if !filter.streamExcluded("default", "secret-pod", "other") {
		t.Error("pod exclusion failed")
	}
	if !filter.streamExcluded("default", "pod", "sidecar") {
		t.Error("container exclusion failed")
	}
	if filter.streamExcluded("default", "pod", "main") {
		t.Error("non-matching stream wrongly excluded")
	}
}

func TestMessageExcluded(t *testing.T) {
	filter := NewLogFilter(nil, nil, nil, []string{"healthz", "^debug:"})
	if !filter.messageExcluded("GET /healthz 200") {
		t.Error("substring regex exclusion failed")
	}
	if !filter.messageExcluded("debug: verbose noise") {
		t.Error("anchored regex exclusion failed")
	}
	if filter.messageExcluded("error: real problem") {
		t.Error("real error wrongly excluded")
	}
}

func TestInvalidRegexIgnored(t *testing.T) {
	filter := NewLogFilter(nil, nil, nil, []string{"[invalid"})
	if len(filter.messages) != 0 {
		t.Error("invalid regex must be skipped, not crash or compile")
	}
	if filter.messageExcluded("[invalid message") {
		t.Error("skipped pattern must never match")
	}
}

func TestNilFilter(t *testing.T) {
	var filter *LogFilter
	if filter.streamExcluded("a", "b", "c") {
		t.Error("nil filter must not exclude streams")
	}
	if filter.messageExcluded("x") {
		t.Error("nil filter must not exclude messages")
	}
}

func TestDetectLogSeverity(t *testing.T) {
	cases := []struct {
		msg  string
		want string
	}{
		{"E1211 14:05:46.015493 some klog error", "error"},
		{"W1211 14:05:46.015493 some klog warning", "warning"},
		{"F1211 14:05:46.015493 fatal klog", "critical"},
		{"I1211 14:05:46.015493 info klog", "info"},
		{"panic: runtime error: nil pointer", "critical"},
		{"fatal: cannot open socket", "critical"},
		{`level=error msg="connection failed"`, "error"},
		{`level=warning msg="slow query"`, "warning"},
		{`level=warn msg="retrying"`, "warning"},
		{`{"level":"error","msg":"failed"}`, "error"},
		{`{"level":"warn","msg":"x"}`, "warning"},
		{"2026/12/11 14:05:45 normal startup message", "info"},
		{"GET /healthz 200", "info"},
		{"user error rate is a metric name not a log level", "info"},
	}
	for _, c := range cases {
		if got := detectLogSeverity(c.msg); got != c.want {
			t.Errorf("detectLogSeverity(%q) = %q, want %q", c.msg, got, c.want)
		}
	}
}
