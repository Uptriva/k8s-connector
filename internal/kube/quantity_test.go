package kube

import "testing"

func TestParseCPUMilli(t *testing.T) {
	cases := []struct {
		in   string
		want float64
	}{
		{"100n", 0.0001},
		{"1u", 0.001},
		{"1m", 1},
		{"55m", 55},
		{"250m", 250},
		{"1", 1000},
		{"2", 2000},
		{"0.5", 500},
		{"0", 0},
		{"", 0},
		{"garbage", 0},
		{" 100m ", 100},
	}
	for _, c := range cases {
		if got := ParseCPUMilli(c.in); got != c.want {
			t.Errorf("ParseCPUMilli(%q) = %v, want %v", c.in, got, c.want)
		}
	}
}

func TestParseMemoryBytes(t *testing.T) {
	cases := []struct {
		in   string
		want uint64
	}{
		{"1Ki", 1024},
		{"1Mi", 1024 * 1024},
		{"47Mi", 47 * 1024 * 1024},
		{"1Gi", 1024 * 1024 * 1024},
		{"2Ti", 2 * 1024 * 1024 * 1024 * 1024},
		{"1000", 1000},
		{"1k", 1000},
		{"1M", 1000 * 1000},
		{"1G", 1000 * 1000 * 1000},
		{"0", 0},
		{"", 0},
		{"garbage", 0},
	}
	for _, c := range cases {
		if got := ParseMemoryBytes(c.in); got != c.want {
			t.Errorf("ParseMemoryBytes(%q) = %v, want %v", c.in, got, c.want)
		}
	}
}

func TestParseMemoryBytesLongestSuffixWins(t *testing.T) {
	got := ParseMemoryBytes("5Mi")
	if got != 5*1024*1024 {
		t.Errorf("5Mi = %d, want %d — binary suffix must win over decimal M", got, 5*1024*1024)
	}
	got = ParseMemoryBytes("5Gi")
	if got != 5*1024*1024*1024 {
		t.Errorf("5Gi = %d, want binary Gi", got)
	}
}
