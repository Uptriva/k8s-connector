package output

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"net/http"
	"strings"
	"time"

	"github.com/uptriva/k8s-connector/internal/config"
	"github.com/uptriva/k8s-connector/internal/model"
)

type WebhookOutput struct {
	cfg    config.WebhookOutput
	client *http.Client
}

func NewWebhookOutput(cfg config.WebhookOutput) *WebhookOutput {
	client := &http.Client{
		Timeout: 15 * time.Second,
		CheckRedirect: func(req *http.Request, via []*http.Request) error {
			return http.ErrUseLastResponse
		},
	}
	if len(cfg.Headers) > 0 && strings.HasPrefix(cfg.URL, "http://") {
		log.Printf("webhook output: url uses plaintext http while custom headers are configured — header values (including credentials) will be sent unencrypted")
	}
	return &WebhookOutput{cfg: cfg, client: client}
}

func (o *WebhookOutput) Name() string { return "webhook" }

func (o *WebhookOutput) SendBatch(ctx context.Context, items []model.Item) error {
	metrics := []model.MetricSample{}
	logs := []model.LogEntry{}
	events := []model.Event{}
	inventory := []model.InventoryReport{}
	for _, item := range items {
		switch v := item.(type) {
		case model.MetricSample:
			metrics = append(metrics, v)
		case model.LogEntry:
			logs = append(logs, v)
		case model.Event:
			events = append(events, v)
		case model.InventoryReport:
			inventory = append(inventory, v)
		}
	}
	payload, err := json.Marshal(map[string]interface{}{
		"source":    "k8s-connector",
		"metrics":   metrics,
		"logs":      logs,
		"events":    events,
		"inventory": inventory,
	})
	if err != nil {
		return err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, o.cfg.URL, bytes.NewReader(payload))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	for k, v := range o.cfg.Headers {
		req.Header.Set(k, v)
	}
	res, err := o.client.Do(req)
	if err != nil {
		return err
	}
	defer res.Body.Close()
	io.Copy(io.Discard, io.LimitReader(res.Body, 1<<20))
	if res.StatusCode >= 300 {
		return fmt.Errorf("webhook returned %d", res.StatusCode)
	}
	return nil
}
