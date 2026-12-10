package model

import "time"

type Kind string

const (
	KindMetric    Kind = "metric"
	KindLog       Kind = "log"
	KindEvent     Kind = "event"
	KindInventory Kind = "inventory"
)

type Item interface {
	ItemKind() Kind
}

type MetricSample struct {
	Ts          time.Time `json:"ts"`
	Namespace   string    `json:"namespace"`
	Pod         string    `json:"pod"`
	Container   string    `json:"container"`
	CPUMilli    float64   `json:"cpu_millicores"`
	MemoryBytes uint64    `json:"memory_bytes"`
}

func (MetricSample) ItemKind() Kind { return KindMetric }

type LogEntry struct {
	EventID   string    `json:"event_id"`
	Ts        time.Time `json:"ts"`
	Source    string    `json:"source"`
	Cluster   string    `json:"cluster"`
	Namespace string    `json:"namespace"`
	Pod       string    `json:"pod"`
	Container string    `json:"container"`
	Severity  string    `json:"severity"`
	Message   string    `json:"message"`
}

func (LogEntry) ItemKind() Kind { return KindLog }

type Event struct {
	Ts        time.Time `json:"ts"`
	UID       string    `json:"uid"`
	Cluster   string    `json:"cluster"`
	Namespace string    `json:"namespace"`
	Object    string    `json:"object"`
	Reason    string    `json:"reason"`
	Severity  string    `json:"severity"`
	Message   string    `json:"message"`
	Count     int32     `json:"count"`
}

func (Event) ItemKind() Kind { return KindEvent }

type NodeInfo struct {
	Name             string `json:"name"`
	Ready            bool   `json:"ready"`
	KubeletVersion   string `json:"kubelet_version"`
	OSImage          string `json:"os_image"`
	Architecture     string `json:"architecture"`
	ContainerRuntime string `json:"container_runtime"`
	Unschedulable    bool   `json:"unschedulable"`
}

type NamespaceInfo struct {
	Name  string `json:"name"`
	Phase string `json:"phase"`
	Pods  int    `json:"pods"`
}

type WorkloadInfo struct {
	Kind            string `json:"kind"`
	Namespace       string `json:"namespace"`
	Name            string `json:"name"`
	ReplicasDesired int32  `json:"replicas_desired"`
	ReplicasReady   int32  `json:"replicas_ready"`
	ReplicasUpdated int32  `json:"replicas_updated"`
}

type PodInfo struct {
	Namespace    string `json:"namespace"`
	Name         string `json:"name"`
	Node         string `json:"node"`
	Phase        string `json:"phase"`
	RestartCount int32  `json:"restart_count"`
	Containers   int    `json:"containers"`
	Ready        bool   `json:"ready"`
}

type InventoryReport struct {
	Ts         time.Time       `json:"ts"`
	Cluster    string          `json:"cluster"`
	Nodes      []NodeInfo      `json:"nodes"`
	Namespaces []NamespaceInfo `json:"namespaces"`
	Workloads  []WorkloadInfo  `json:"workloads"`
	Pods       []PodInfo       `json:"pods"`
	Truncated  bool            `json:"truncated"`
}

func (InventoryReport) ItemKind() Kind { return KindInventory }
