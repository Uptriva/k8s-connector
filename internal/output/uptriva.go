package output

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"time"

	"github.com/uptriva/k8s-connector/internal/config"
	"github.com/uptriva/k8s-connector/internal/model"
)

type UptrivaOutput struct {
	cfg     config.UptrivaOutput
	cluster string
	client  *http.Client
}

func NewUptrivaOutput(cfg config.UptrivaOutput, cluster string) (*UptrivaOutput, error) {
	if u, err := url.Parse(cfg.Endpoint); err != nil || u.Scheme == "" || u.Host == "" {
		return nil, fmt.Errorf("invalid uptriva endpoint %q", cfg.Endpoint)
	} else if u.Scheme != "https" {
		h := u.Hostname()
		if u.Scheme != "http" || (h != "localhost" && h != "127.0.0.1" && h != "::1") {
			return nil, fmt.Errorf("uptriva endpoint must use https (got %q) — refusing to send the bearer token in plaintext", cfg.Endpoint)
		}
	}
	client := &http.Client{
		Timeout: 20 * time.Second,
		CheckRedirect: func(req *http.Request, via []*http.Request) error {
			return http.ErrUseLastResponse
		},
	}
	return &UptrivaOutput{cfg: cfg, cluster: cluster, client: client}, nil
}

func (o *UptrivaOutput) Name() string { return "uptriva" }

func (o *UptrivaOutput) post(ctx context.Context, path string, payload interface{}) error {
	body, err := json.Marshal(payload)
	if err != nil {
		return err
	}
	endpoint := fmt.Sprintf("%s%s", o.cfg.Endpoint, path)
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, bytes.NewReader(body))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Authorization", "Bearer "+o.cfg.Token)
	res, err := o.client.Do(req)
	if err != nil {
		return err
	}
	defer res.Body.Close()
	io.Copy(io.Discard, io.LimitReader(res.Body, 1<<20))
	if res.StatusCode >= 300 {
		return fmt.Errorf("uptriva ingest %s returned %d", path, res.StatusCode)
	}
	return nil
}

type kubeMetricSample struct {
	Ts          string  `json:"ts"`
	Namespace   string  `json:"namespace"`
	Pod         string  `json:"pod"`
	Container   string  `json:"container"`
	CPUMilli    float64 `json:"cpu_millicores"`
	MemoryBytes uint64  `json:"memory_bytes"`
}

type ingestLog struct {
	EventID   string `json:"event_id"`
	Ts        string `json:"ts"`
	Source    string `json:"source"`
	Namespace string `json:"namespace"`
	Pod       string `json:"pod"`
	Container string `json:"container"`
	Severity  string `json:"severity"`
	Message   string `json:"message"`
}

type ingestEvent struct {
	Ts       string `json:"ts"`
	Kind     string `json:"kind"`
	Action   string `json:"action"`
	Target   string `json:"target"`
	Detail   string `json:"detail"`
	Severity string `json:"severity"`
	Count    int32  `json:"count"`
}

func (o *UptrivaOutput) SendBatch(ctx context.Context, items []model.Item) error {
	metrics := []kubeMetricSample{}
	logs := []ingestLog{}
	events := []ingestEvent{}
	var inventory *model.InventoryReport
	for _, item := range items {
		switch v := item.(type) {
		case model.MetricSample:
			metrics = append(metrics, kubeMetricSample{
				Ts:          v.Ts.UTC().Format(time.RFC3339Nano),
				Namespace:   v.Namespace,
				Pod:         v.Pod,
				Container:   v.Container,
				CPUMilli:    v.CPUMilli,
				MemoryBytes: v.MemoryBytes,
			})
		case model.LogEntry:
			logs = append(logs, ingestLog{
				EventID:   v.EventID,
				Ts:        v.Ts.UTC().Format(time.RFC3339Nano),
				Source:    v.Source,
				Namespace: v.Namespace,
				Pod:       v.Pod,
				Container: v.Container,
				Severity:  v.Severity,
				Message:   v.Message,
			})
		case model.Event:
			events = append(events, ingestEvent{
				Ts:       v.Ts.UTC().Format(time.RFC3339Nano),
				Kind:     "kubernetes",
				Action:   v.Reason,
				Target:   v.Namespace + "/" + v.Object,
				Detail:   v.Message,
				Severity: v.Severity,
				Count:    v.Count,
			})
		case model.InventoryReport:
			report := v
			inventory = &report
		}
	}
	if len(metrics) > 0 {
		if err := o.post(ctx, "/api/v1/uptime/ingest/kube-metrics", map[string]interface{}{"samples": metrics}); err != nil {
			return err
		}
	}
	if len(logs) > 0 {
		if err := o.post(ctx, "/api/v1/uptime/ingest/logs", map[string]interface{}{"logs": logs}); err != nil {
			return err
		}
	}
	if len(events) > 0 {
		if err := o.post(ctx, "/api/v1/uptime/ingest/events", map[string]interface{}{"events": events}); err != nil {
			return err
		}
	}
	if inventory != nil {
		if err := o.post(ctx, "/api/v1/uptime/ingest/inventory", map[string]interface{}{"inventory": canonicalInventory(*inventory)}); err != nil {
			return err
		}
	}
	return nil
}

func canonicalInventory(report model.InventoryReport) map[string]interface{} {
	clusterItems := make([]map[string]interface{}, 0, len(report.Nodes)+len(report.Namespaces))
	for _, node := range report.Nodes {
		ready := "NotReady"
		if node.Ready {
			ready = "Ready"
		}
		clusterItems = append(clusterItems, map[string]interface{}{
			"itype":    "node",
			"name":     node.Name,
			"ready":    ready,
			"roles":    node.Roles,
			"version":  node.KubeletVersion,
			"os_image": node.OSImage,
		})
	}
	for _, ns := range report.Namespaces {
		clusterItems = append(clusterItems, map[string]interface{}{
			"itype": "namespace",
			"name":  ns.Name,
			"phase": ns.Phase,
		})
	}
	return map[string]interface{}{
		"ts":          report.Ts.UTC().Format(time.RFC3339Nano),
		"cluster":     report.Cluster,
		"kubernetes":  clusterItems,
		"kube_deploy": report.Workloads,
		"kube_pods":   report.Pods,
		"truncated":   report.Truncated,
	}
}
