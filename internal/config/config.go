package config

import (
	"bytes"
	"fmt"
	"os"
	"time"

	"gopkg.in/yaml.v3"
)

type MetricsCollect struct {
	Enabled         bool `yaml:"enabled"`
	IntervalSeconds int  `yaml:"interval_seconds"`
}

type InventoryCollect struct {
	Enabled         bool `yaml:"enabled"`
	IntervalSeconds int  `yaml:"interval_seconds"`
	MaxPods         int  `yaml:"max_pods"`
}

type EventsCollect struct {
	Enabled         bool `yaml:"enabled"`
	IntervalSeconds int  `yaml:"interval_seconds"`
	IncludeNormal   bool `yaml:"include_normal"`
}

type LogsCollect struct {
	Enabled           bool     `yaml:"enabled"`
	MaxStreams        int      `yaml:"max_streams"`
	ExcludeNamespaces []string `yaml:"exclude_namespaces"`
	ExcludePods       []string `yaml:"exclude_pods"`
	ExcludeContainers []string `yaml:"exclude_containers"`
	ExcludeMessages   []string `yaml:"exclude_messages"`
}

type Collect struct {
	Metrics   MetricsCollect   `yaml:"metrics"`
	Inventory InventoryCollect `yaml:"inventory"`
	Events    EventsCollect    `yaml:"events"`
	Logs      LogsCollect      `yaml:"logs"`
}

type Cluster struct {
	Name       string `yaml:"name"`
	Kubeconfig string `yaml:"kubeconfig"`
}

type UptrivaOutput struct {
	Enabled  bool   `yaml:"enabled"`
	Endpoint string `yaml:"endpoint"`
	Token    string `yaml:"token"`
}

type WebhookOutput struct {
	Enabled bool              `yaml:"enabled"`
	URL     string            `yaml:"url"`
	Headers map[string]string `yaml:"headers"`
}

type PrometheusOutput struct {
	Enabled bool   `yaml:"enabled"`
	Listen  string `yaml:"listen"`
}

type Outputs struct {
	Uptriva    UptrivaOutput    `yaml:"uptriva"`
	Webhook    WebhookOutput    `yaml:"webhook"`
	Prometheus PrometheusOutput `yaml:"prometheus"`
}

type Batch struct {
	Size         int `yaml:"size"`
	FlushSeconds int `yaml:"flush_seconds"`
}

type Update struct {
	Enabled       *bool  `yaml:"enabled"`
	IntervalHours int    `yaml:"interval_hours"`
	Repo          string `yaml:"repo"`
}

type Config struct {
	Cluster Cluster `yaml:"cluster"`
	Collect Collect `yaml:"collect"`
	Outputs Outputs `yaml:"outputs"`
	Batch   Batch   `yaml:"batch"`
	Update  Update  `yaml:"update"`
}

func Load(path string) (*Config, error) {
	b, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("read config: %w", err)
	}
	var c Config
	decoder := yaml.NewDecoder(bytes.NewReader(b))
	decoder.KnownFields(true)
	if err := decoder.Decode(&c); err != nil {
		return nil, fmt.Errorf("parse config: %w", err)
	}
	if c.Cluster.Name == "" {
		c.Cluster.Name = "default"
	}
	if c.Collect.Metrics.IntervalSeconds <= 0 {
		c.Collect.Metrics.IntervalSeconds = 60
	}
	if c.Collect.Inventory.IntervalSeconds <= 0 {
		c.Collect.Inventory.IntervalSeconds = 300
	}
	if c.Collect.Inventory.MaxPods <= 0 {
		c.Collect.Inventory.MaxPods = 2000
	}
	if c.Collect.Events.IntervalSeconds <= 0 {
		c.Collect.Events.IntervalSeconds = 30
	}
	if c.Collect.Logs.MaxStreams <= 0 {
		c.Collect.Logs.MaxStreams = 50
	}
	if c.Batch.Size <= 0 {
		c.Batch.Size = 200
	}
	if c.Batch.FlushSeconds <= 0 {
		c.Batch.FlushSeconds = 10
	}
	if c.Update.Enabled == nil {
		enabled := true
		c.Update.Enabled = &enabled
	}
	if c.Update.IntervalHours <= 0 {
		c.Update.IntervalHours = 6
	}
	if c.Update.Repo == "" {
		c.Update.Repo = "uptriva/k8s-connector"
	}
	c.Cluster.Kubeconfig = os.ExpandEnv(c.Cluster.Kubeconfig)
	c.Outputs.Uptriva.Token = os.ExpandEnv(c.Outputs.Uptriva.Token)
	for k, v := range c.Outputs.Webhook.Headers {
		c.Outputs.Webhook.Headers[k] = os.ExpandEnv(v)
	}
	return &c, nil
}

func (c *Config) FlushInterval() time.Duration {
	return time.Duration(c.Batch.FlushSeconds) * time.Second
}
