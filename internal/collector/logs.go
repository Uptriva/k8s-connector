package collector

import (
	"bufio"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"log"
	"net/url"
	"path"
	"regexp"
	"strings"
	"sync"
	"time"

	"github.com/uptriva/k8s-connector/internal/kube"
	"github.com/uptriva/k8s-connector/internal/model"
)

const logReconcileInterval = 15 * time.Second

type logStream struct {
	cancel context.CancelFunc
}

type LogFilter struct {
	namespaces []string
	pods       []string
	containers []string
	messages   []*regexp.Regexp
}

func NewLogFilter(namespaces, pods, containers, messagePatterns []string) *LogFilter {
	filter := &LogFilter{namespaces: namespaces, pods: pods, containers: containers}
	for _, pattern := range messagePatterns {
		compiled, err := regexp.Compile(pattern)
		if err != nil {
			log.Printf("collector logs: ignoring invalid message exclusion pattern %q: %v", pattern, err)
			continue
		}
		filter.messages = append(filter.messages, compiled)
	}
	return filter
}

func patternMatch(pattern, value string) bool {
	if pattern == value {
		return true
	}
	matched, err := path.Match(pattern, value)
	return err == nil && matched
}

func anyPatternMatch(patterns []string, value string) bool {
	for _, pattern := range patterns {
		if patternMatch(pattern, value) {
			return true
		}
	}
	return false
}

func (f *LogFilter) streamExcluded(namespace, pod, container string) bool {
	if f == nil {
		return false
	}
	return anyPatternMatch(f.namespaces, namespace) ||
		anyPatternMatch(f.pods, pod) ||
		anyPatternMatch(f.containers, container)
}

func (f *LogFilter) messageExcluded(message string) bool {
	if f == nil {
		return false
	}
	for _, pattern := range f.messages {
		if pattern.MatchString(message) {
			return true
		}
	}
	return false
}

type podListItem struct {
	Namespace  string
	Name       string
	UID        string
	Phase      string
	Containers []string
}

type LogsCollector struct {
	client     *kube.Client
	cluster    string
	maxStreams int
	filter     *LogFilter
	mu         sync.Mutex
	streams    map[string]*logStream
}

func NewLogsCollector(client *kube.Client, cluster string, maxStreams int, filter *LogFilter) *LogsCollector {
	return &LogsCollector{
		client:     client,
		cluster:    cluster,
		maxStreams: maxStreams,
		filter:     filter,
		streams:    map[string]*logStream{},
	}
}

func (c *LogsCollector) Name() string { return "logs" }

func streamKey(namespace, pod, container string) string {
	return namespace + "/" + pod + "/" + container
}

func (c *LogsCollector) listPods(ctx context.Context) []podListItem {
	reqCtx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	var list struct {
		Items []struct {
			Metadata struct {
				Name      string `json:"name"`
				Namespace string `json:"namespace"`
				UID       string `json:"uid"`
			} `json:"metadata"`
			Spec struct {
				Containers []struct {
					Name string `json:"name"`
				} `json:"containers"`
			} `json:"spec"`
			Status struct {
				Phase string `json:"phase"`
			} `json:"status"`
		} `json:"items"`
	}
	if err := c.client.GetJSON(reqCtx, "/api/v1/pods", &list); err != nil {
		return nil
	}
	pods := make([]podListItem, 0, len(list.Items))
	for _, item := range list.Items {
		pod := podListItem{
			Namespace: item.Metadata.Namespace,
			Name:      item.Metadata.Name,
			UID:       item.Metadata.UID,
			Phase:     item.Status.Phase,
		}
		for _, container := range item.Spec.Containers {
			if container.Name != "" {
				pod.Containers = append(pod.Containers, container.Name)
			}
		}
		pods = append(pods, pod)
	}
	return pods
}

func parseTimestampLine(line string) (time.Time, string) {
	idx := strings.IndexByte(line, ' ')
	if idx <= 0 {
		return time.Now().UTC(), line
	}
	ts, err := time.Parse(time.RFC3339Nano, line[:idx])
	if err != nil {
		return time.Now().UTC(), line
	}
	return ts.UTC(), strings.TrimPrefix(line[idx+1:], " ")
}

func logEventID(parts ...string) string {
	sum := sha256.Sum256([]byte(strings.Join(parts, "|")))
	return hex.EncodeToString(sum[:16])
}

func (c *LogsCollector) streamContainerLog(ctx context.Context, pod podListItem, container string, since time.Time, handle func(string)) error {
	query := url.Values{}
	query.Set("container", container)
	query.Set("follow", "true")
	query.Set("timestamps", "true")
	query.Set("sinceTime", since.UTC().Format(time.RFC3339Nano))
	reqPath := "/api/v1/namespaces/" + url.PathEscape(pod.Namespace) + "/pods/" + url.PathEscape(pod.Name) + "/log"
	resp, err := c.client.DoRequest(ctx, reqPath, query)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	scanner := bufio.NewScanner(resp.Body)
	scanner.Buffer(make([]byte, 1024), 256*1024)
	for scanner.Scan() {
		handle(scanner.Text())
	}
	return scanner.Err()
}

func (c *LogsCollector) streamContainer(ctx context.Context, pod podListItem, container string, out chan<- model.Item) {
	since := time.Now().UTC().Add(-2 * time.Minute)
	for {
		select {
		case <-ctx.Done():
			return
		default:
		}
		_ = c.streamContainerLog(ctx, pod, container, since, func(line string) {
			ts, message := parseTimestampLine(line)
			if message == "" {
				return
			}
			if ts.After(since) {
				since = ts
			}
			if c.filter.messageExcluded(message) {
				return
			}
			entry := model.LogEntry{
				EventID:   logEventID(c.cluster, pod.UID, container, ts.Format(time.RFC3339Nano), message),
				Ts:        ts,
				Source:    "kubernetes",
				Cluster:   c.cluster,
				Namespace: pod.Namespace,
				Pod:       pod.Name,
				Container: container,
				Severity:  detectLogSeverity(message),
				Message:   message,
			}
			select {
			case out <- entry:
			case <-ctx.Done():
			}
		})
		select {
		case <-ctx.Done():
			return
		default:
		}
		since = since.Add(time.Nanosecond)
		time.Sleep(5 * time.Second)
	}
}

func detectLogSeverity(message string) string {
	lower := strings.ToLower(message)
	if len(message) > 1 && message[0] == 'F' && message[1] >= '0' && message[1] <= '9' {
		return "critical"
	}
	if strings.HasPrefix(lower, "panic:") || strings.HasPrefix(lower, "fatal:") {
		return "critical"
	}
	if len(message) > 1 && message[0] == 'E' && message[1] >= '0' && message[1] <= '9' {
		return "error"
	}
	if strings.Contains(lower, "level=error") || strings.Contains(lower, `"level":"error"`) {
		return "error"
	}
	if len(message) > 1 && message[0] == 'W' && message[1] >= '0' && message[1] <= '9' {
		return "warning"
	}
	if strings.Contains(lower, "level=warn") || strings.Contains(lower, `"level":"warn"`) {
		return "warning"
	}
	return "info"
}

func (c *LogsCollector) reconcile(ctx context.Context, out chan<- model.Item) {
	pods := c.listPods(ctx)
	desired := map[string]podListItem{}
	for _, pod := range pods {
		if pod.Phase != "Running" {
			continue
		}
		for _, container := range pod.Containers {
			if c.filter.streamExcluded(pod.Namespace, pod.Name, container) {
				continue
			}
			desired[streamKey(pod.Namespace, pod.Name, container)] = pod
		}
	}
	c.mu.Lock()
	for key, stream := range c.streams {
		if _, ok := desired[key]; !ok {
			stream.cancel()
			delete(c.streams, key)
		}
	}
	for key, pod := range desired {
		if _, exists := c.streams[key]; exists || len(c.streams) >= c.maxStreams {
			continue
		}
		parts := strings.Split(key, "/")
		if len(parts) != 3 {
			continue
		}
		streamCtx, cancel := context.WithCancel(ctx)
		c.streams[key] = &logStream{cancel: cancel}
		go c.streamContainer(streamCtx, pod, parts[2], out)
	}
	c.mu.Unlock()
}

func (c *LogsCollector) Start(ctx context.Context, out chan<- model.Item) error {
	go func() {
		for {
			c.reconcile(ctx, out)
			select {
			case <-ctx.Done():
				return
			case <-time.After(logReconcileInterval):
			}
		}
	}()
	return nil
}
