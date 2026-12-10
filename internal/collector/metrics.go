package collector

import (
	"context"
	"log"
	"time"

	"github.com/uptriva/k8s-connector/internal/kube"
	"github.com/uptriva/k8s-connector/internal/model"
)

type MetricsCollector struct {
	client   *kube.Client
	interval time.Duration
}

func NewMetricsCollector(client *kube.Client, interval time.Duration) *MetricsCollector {
	return &MetricsCollector{client: client, interval: interval}
}

func (c *MetricsCollector) Name() string { return "metrics" }

func (c *MetricsCollector) collect(ctx context.Context) ([]model.MetricSample, error) {
	reqCtx, cancel := context.WithTimeout(ctx, 20*time.Second)
	defer cancel()
	var list struct {
		Items []struct {
			Metadata struct {
				Name      string `json:"name"`
				Namespace string `json:"namespace"`
			} `json:"metadata"`
			Timestamp  string `json:"timestamp"`
			Containers []struct {
				Name  string `json:"name"`
				Usage struct {
					CPU    string `json:"cpu"`
					Memory string `json:"memory"`
				} `json:"usage"`
			} `json:"containers"`
		} `json:"items"`
	}
	if err := c.client.GetJSON(reqCtx, "/apis/metrics.k8s.io/v1beta1/pods", &list); err != nil {
		return nil, err
	}
	now := time.Now().UTC()
	samples := make([]model.MetricSample, 0, len(list.Items)*2)
	for _, item := range list.Items {
		ts := now
		if item.Timestamp != "" {
			if parsed, err := time.Parse(time.RFC3339, item.Timestamp); err == nil {
				ts = parsed.UTC()
			}
		}
		for _, container := range item.Containers {
			if container.Name == "" {
				continue
			}
			samples = append(samples, model.MetricSample{
				Ts:          ts,
				Namespace:   item.Metadata.Namespace,
				Pod:         item.Metadata.Name,
				Container:   container.Name,
				CPUMilli:    kube.ParseCPUMilli(container.Usage.CPU),
				MemoryBytes: kube.ParseMemoryBytes(container.Usage.Memory),
			})
		}
	}
	return samples, nil
}

func (c *MetricsCollector) Start(ctx context.Context, out chan<- model.Item) error {
	go func() {
		failures := 0
		collect := func() {
			samples, err := c.collect(ctx)
			if err != nil {
				failures++
				if failures == 1 || failures%20 == 0 {
					log.Printf("collector metrics: %v", err)
				}
				return
			}
			failures = 0
			for _, sample := range samples {
				select {
				case out <- sample:
				case <-ctx.Done():
					return
				}
			}
		}
		collect()
		ticker := time.NewTicker(c.interval)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				collect()
			}
		}
	}()
	return nil
}
