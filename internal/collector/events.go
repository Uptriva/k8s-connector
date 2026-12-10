package collector

import (
	"context"
	"fmt"
	"log"
	"net/url"
	"sync"
	"time"

	"github.com/uptriva/k8s-connector/internal/kube"
	"github.com/uptriva/k8s-connector/internal/model"
)

const maxEventDedupeEntries = 20000

type EventsCollector struct {
	client        *kube.Client
	cluster       string
	interval      time.Duration
	includeNormal bool
	mu            sync.Mutex
	seen          map[string]int32
}

func NewEventsCollector(client *kube.Client, cluster string, interval time.Duration, includeNormal bool) *EventsCollector {
	return &EventsCollector{
		client:        client,
		cluster:       cluster,
		interval:      interval,
		includeNormal: includeNormal,
		seen:          map[string]int32{},
	}
}

func (c *EventsCollector) Name() string { return "events" }

func (c *EventsCollector) fetchEvents(ctx context.Context, filterType bool) ([]model.Event, error) {
	query := url.Values{}
	if filterType && !c.includeNormal {
		query.Set("fieldSelector", "type=Warning")
	}
	var list struct {
		Items []struct {
			Metadata struct {
				UID       string `json:"uid"`
				Namespace string `json:"namespace"`
			} `json:"metadata"`
			InvolvedObject struct {
				Kind string `json:"kind"`
				Name string `json:"name"`
			} `json:"involvedObject"`
			Type          string `json:"type"`
			Reason        string `json:"reason"`
			Message       string `json:"message"`
			Count         int32  `json:"count"`
			LastTimestamp string `json:"lastTimestamp"`
			EventTime     string `json:"eventTime"`
		} `json:"items"`
	}
	reqCtx, cancel := context.WithTimeout(ctx, 20*time.Second)
	defer cancel()
	if err := c.client.GetJSONQuery(reqCtx, "/api/v1/events", query, &list); err != nil {
		return nil, err
	}
	events := make([]model.Event, 0, len(list.Items))
	for _, item := range list.Items {
		if !c.includeNormal && item.Type != "Warning" {
			continue
		}
		ts := time.Now().UTC()
		if item.LastTimestamp != "" {
			if parsed, err := time.Parse(time.RFC3339, item.LastTimestamp); err == nil {
				ts = parsed.UTC()
			}
		} else if item.EventTime != "" {
			if parsed, err := time.Parse(time.RFC3339, item.EventTime); err == nil {
				ts = parsed.UTC()
			}
		}
		severity := "warning"
		if item.Type == "Normal" {
			severity = "info"
		}
		object := item.InvolvedObject.Kind + "/" + item.InvolvedObject.Name
		events = append(events, model.Event{
			Ts:        ts,
			UID:       item.Metadata.UID,
			Cluster:   c.cluster,
			Namespace: item.Metadata.Namespace,
			Object:    object,
			Reason:    item.Reason,
			Severity:  severity,
			Message:   item.Message,
			Count:     item.Count,
		})
	}
	return events, nil
}

func (c *EventsCollector) fresh(events []model.Event) []model.Event {
	c.mu.Lock()
	defer c.mu.Unlock()
	if len(c.seen) > maxEventDedupeEntries {
		c.seen = map[string]int32{}
	}
	out := make([]model.Event, 0, len(events))
	for _, event := range events {
		key := event.UID
		if key == "" {
			key = fmt.Sprintf("%s|%s|%s", event.Namespace, event.Object, event.Reason)
		}
		if prev, ok := c.seen[key]; ok && prev >= event.Count {
			continue
		}
		c.seen[key] = event.Count
		out = append(out, event)
	}
	return out
}

func (c *EventsCollector) Start(ctx context.Context, out chan<- model.Item) error {
	go func() {
		filterType := true
		failures := 0
		collect := func() {
			events, err := c.fetchEvents(ctx, filterType)
			if err != nil && filterType {
				events, err = c.fetchEvents(ctx, false)
				if err == nil {
					filterType = false
					log.Printf("collector events: fieldSelector unsupported, filtering client-side")
				}
			}
			if err != nil {
				failures++
				if failures == 1 || failures%20 == 0 {
					log.Printf("collector events: %v", err)
				}
				return
			}
			failures = 0
			for _, event := range c.fresh(events) {
				select {
				case out <- event:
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
