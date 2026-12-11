package config

import (
	"os"
	"path/filepath"
	"testing"
)

func writeConfig(t *testing.T, body string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "config.yaml")
	if err := os.WriteFile(path, []byte(body), 0600); err != nil {
		t.Fatal(err)
	}
	return path
}

func TestDefaults(t *testing.T) {
	path := writeConfig(t, "cluster:\n  name: test\n")
	c, err := Load(path)
	if err != nil {
		t.Fatal(err)
	}
	if c.Collect.Metrics.IntervalSeconds != 60 {
		t.Errorf("metrics interval default = %d", c.Collect.Metrics.IntervalSeconds)
	}
	if c.Collect.Inventory.IntervalSeconds != 300 {
		t.Errorf("inventory interval default = %d", c.Collect.Inventory.IntervalSeconds)
	}
	if c.Collect.Events.IntervalSeconds != 30 {
		t.Errorf("events interval default = %d", c.Collect.Events.IntervalSeconds)
	}
	if c.Batch.Size != 200 || c.Batch.FlushSeconds != 10 {
		t.Errorf("batch defaults = %d/%ds", c.Batch.Size, c.Batch.FlushSeconds)
	}
}

func TestEnvExpansion(t *testing.T) {
	t.Setenv("TEST_K8S_TOKEN", "conn_tok999")
	path := writeConfig(t, "outputs:\n  uptriva:\n    token: ${TEST_K8S_TOKEN}\n")
	c, err := Load(path)
	if err != nil {
		t.Fatal(err)
	}
	if c.Outputs.Uptriva.Token != "conn_tok999" {
		t.Errorf("token expansion = %q", c.Outputs.Uptriva.Token)
	}
}

func TestMissingFile(t *testing.T) {
	if _, err := Load("/nonexistent/config.yaml"); err == nil {
		t.Error("expected error for missing file")
	}
}

func TestUnknownKeyRejected(t *testing.T) {
	path := writeConfig(t, "outputs:\n  uptriva:\n    tokn: typo-should-fail\n")
	if _, err := Load(path); err == nil {
		t.Error("typo config key must be rejected, not silently ignored")
	}
}
