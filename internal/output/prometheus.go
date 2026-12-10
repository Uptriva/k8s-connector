package output

import (
	"context"
	"fmt"
	"log"
	"net/http"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/uptriva/k8s-connector/internal/config"
	"github.com/uptriva/k8s-connector/internal/model"
)

const maxSeries = 20000

type podMetric struct {
	cpuMilli    float64
	memoryBytes uint64
	updatedAt   time.Time
	ts          time.Time
}

type workloadKey struct {
	kind      string
	namespace string
	name      string
}

type workloadState struct {
	desired   int32
	ready     int32
	updatedAt time.Time
}

type PrometheusOutput struct {
	cfg         config.PrometheusOutput
	cluster     string
	mu          sync.RWMutex
	metrics     map[string]podMetric
	restarts    map[string]int32
	restartsTs  time.Time
	workloads   map[workloadKey]workloadState
	eventCounts map[string]uint64
	server      *http.Server
	warned      bool
}

func NewPrometheusOutput(cfg config.PrometheusOutput, cluster string) *PrometheusOutput {
	return &PrometheusOutput{
		cfg:         cfg,
		cluster:     cluster,
		metrics:     map[string]podMetric{},
		restarts:    map[string]int32{},
		workloads:   map[workloadKey]workloadState{},
		eventCounts: map[string]uint64{},
	}
}

func (o *PrometheusOutput) Name() string { return "prometheus" }

func podKey(namespace, pod, container string) string {
	return namespace + "|" + pod + "|" + container
}

func (o *PrometheusOutput) SendBatch(ctx context.Context, items []model.Item) error {
	o.mu.Lock()
	defer o.mu.Unlock()
	now := time.Now()
	for k, e := range o.metrics {
		if now.Sub(e.updatedAt) > 30*time.Minute {
			delete(o.metrics, k)
		}
	}
	for _, item := range items {
		switch v := item.(type) {
		case model.MetricSample:
			k := podKey(v.Namespace, v.Pod, v.Container)
			if _, exists := o.metrics[k]; !exists && len(o.metrics) >= maxSeries {
				if !o.warned {
					log.Printf("prometheus output: series cap %d reached, dropping new series", maxSeries)
					o.warned = true
				}
				continue
			}
			o.metrics[k] = podMetric{cpuMilli: v.CPUMilli, memoryBytes: v.MemoryBytes, updatedAt: now, ts: v.Ts}
		case model.Event:
			k := v.Namespace + "|" + v.Reason
			o.eventCounts[k] += 1
		case model.InventoryReport:
			o.restarts = map[string]int32{}
			for _, pod := range v.Pods {
				if pod.RestartCount > 0 {
					o.restarts[pod.Namespace+"|"+pod.Name] = pod.RestartCount
				}
			}
			o.restartsTs = v.Ts
			for _, w := range v.Workloads {
				o.workloads[workloadKey{kind: w.Kind, namespace: w.Namespace, name: w.Name}] = workloadState{
					desired:   w.ReplicasDesired,
					ready:     w.ReplicasReady,
					updatedAt: now,
				}
			}
		}
	}
	return nil
}

func escLabel(v string) string {
	return strings.NewReplacer("\\", "\\\\", "\"", "\\\"", "\n", "\\n").Replace(v)
}

func sortedKeys[V any](m map[string]V) []string {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	return keys
}

func (o *PrometheusOutput) renderMetrics() string {
	o.mu.RLock()
	defer o.mu.RUnlock()
	var b strings.Builder
	clusterLabel := escLabel(o.cluster)

	b.WriteString("# HELP kube_pod_container_cpu_millicores CPU usage in millicores per pod container\n# TYPE kube_pod_container_cpu_millicores gauge\n")
	for _, k := range sortedKeys(o.metrics) {
		parts := strings.SplitN(k, "|", 3)
		m := o.metrics[k]
		fmt.Fprintf(&b, "kube_pod_container_cpu_millicores{cluster=\"%s\",namespace=\"%s\",pod=\"%s\",container=\"%s\"} %g %d\n",
			clusterLabel, escLabel(parts[0]), escLabel(parts[1]), escLabel(parts[2]), m.cpuMilli, m.ts.UnixMilli())
	}
	b.WriteString("# HELP kube_pod_container_memory_bytes Memory usage in bytes per pod container\n# TYPE kube_pod_container_memory_bytes gauge\n")
	for _, k := range sortedKeys(o.metrics) {
		parts := strings.SplitN(k, "|", 3)
		m := o.metrics[k]
		fmt.Fprintf(&b, "kube_pod_container_memory_bytes{cluster=\"%s\",namespace=\"%s\",pod=\"%s\",container=\"%s\"} %d %d\n",
			clusterLabel, escLabel(parts[0]), escLabel(parts[1]), escLabel(parts[2]), m.memoryBytes, m.ts.UnixMilli())
	}
	b.WriteString("# HELP kube_pod_container_restarts Total container restart count per pod\n# TYPE kube_pod_container_restarts gauge\n")
	for _, k := range sortedKeys(o.restarts) {
		parts := strings.SplitN(k, "|", 2)
		fmt.Fprintf(&b, "kube_pod_container_restarts{cluster=\"%s\",namespace=\"%s\",pod=\"%s\"} %d %d\n",
			clusterLabel, escLabel(parts[0]), escLabel(parts[1]), o.restarts[k], o.restartsTs.UnixMilli())
	}
	b.WriteString("# HELP kube_workload_replicas_desired Desired replicas per workload\n# TYPE kube_workload_replicas_desired gauge\n")
	b.WriteString("# HELP kube_workload_replicas_ready Ready replicas per workload\n# TYPE kube_workload_replicas_ready gauge\n")
	keys := make([]workloadKey, 0, len(o.workloads))
	for k := range o.workloads {
		keys = append(keys, k)
	}
	sort.Slice(keys, func(i, j int) bool {
		if keys[i].namespace != keys[j].namespace {
			return keys[i].namespace < keys[j].namespace
		}
		return keys[i].name < keys[j].name
	})
	for _, k := range keys {
		w := o.workloads[k]
		labels := fmt.Sprintf("{cluster=\"%s\",kind=\"%s\",namespace=\"%s\",name=\"%s\"}", clusterLabel, escLabel(k.kind), escLabel(k.namespace), escLabel(k.name))
		fmt.Fprintf(&b, "kube_workload_replicas_desired%s %d\n", labels, w.desired)
		fmt.Fprintf(&b, "kube_workload_replicas_ready%s %d\n", labels, w.ready)
	}
	b.WriteString("# HELP kubernetes_events_total Kubernetes events seen by the connector\n# TYPE kubernetes_events_total counter\n")
	for _, k := range sortedKeys(o.eventCounts) {
		parts := strings.SplitN(k, "|", 2)
		fmt.Fprintf(&b, "kubernetes_events_total{cluster=\"%s\",namespace=\"%s\",reason=\"%s\"} %d\n",
			clusterLabel, escLabel(parts[0]), escLabel(parts[1]), o.eventCounts[k])
	}
	return b.String()
}

func (o *PrometheusOutput) Start(ctx context.Context) {
	listen := o.cfg.Listen
	if listen == "" {
		listen = ":9100"
	}
	mux := http.NewServeMux()
	mux.HandleFunc("GET /metrics", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/plain; version=0.0.4")
		w.Write([]byte(o.renderMetrics()))
	})
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		w.Write([]byte("ok"))
	})
	o.server = &http.Server{
		Addr:              listen,
		Handler:           mux,
		ReadHeaderTimeout: 10 * time.Second,
		ReadTimeout:       30 * time.Second,
		WriteTimeout:      30 * time.Second,
		IdleTimeout:       60 * time.Second,
		MaxHeaderBytes:    1 << 20,
	}
	go func() {
		<-ctx.Done()
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		o.server.Shutdown(shutdownCtx)
	}()
	go func() {
		if err := o.server.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			log.Printf("prometheus output: %v", err)
		}
	}()
	log.Printf("prometheus output listening on %s", listen)
}
