package collector

import (
	"context"
	"log"
	"net/url"
	"strconv"
	"time"

	"github.com/uptriva/k8s-connector/internal/kube"
	"github.com/uptriva/k8s-connector/internal/model"
)

type InventoryCollector struct {
	client   *kube.Client
	cluster  string
	interval time.Duration
	maxPods  int
}

func NewInventoryCollector(client *kube.Client, cluster string, interval time.Duration, maxPods int) *InventoryCollector {
	return &InventoryCollector{client: client, cluster: cluster, interval: interval, maxPods: maxPods}
}

func (c *InventoryCollector) Name() string { return "inventory" }

func (c *InventoryCollector) collectNodes(ctx context.Context) []model.NodeInfo {
	var list struct {
		Items []struct {
			Metadata struct {
				Name string `json:"name"`
			} `json:"metadata"`
			Spec struct {
				Unschedulable bool `json:"unschedulable"`
			} `json:"spec"`
			Status struct {
				NodeInfo struct {
					KubeletVersion   string `json:"kubeletVersion"`
					OSImage          string `json:"osImage"`
					Architecture     string `json:"architecture"`
					ContainerRuntime string `json:"containerRuntimeVersion"`
				} `json:"nodeInfo"`
				Conditions []struct {
					Type   string `json:"type"`
					Status string `json:"status"`
				} `json:"conditions"`
			} `json:"status"`
		} `json:"items"`
	}
	if err := c.client.GetJSON(ctx, "/api/v1/nodes", &list); err != nil {
		log.Printf("collector inventory: nodes: %v", err)
		return nil
	}
	nodes := make([]model.NodeInfo, 0, len(list.Items))
	for _, item := range list.Items {
		ready := false
		for _, cond := range item.Status.Conditions {
			if cond.Type == "Ready" && cond.Status == "True" {
				ready = true
			}
		}
		nodes = append(nodes, model.NodeInfo{
			Name:             item.Metadata.Name,
			Ready:            ready,
			KubeletVersion:   item.Status.NodeInfo.KubeletVersion,
			OSImage:          item.Status.NodeInfo.OSImage,
			Architecture:     item.Status.NodeInfo.Architecture,
			ContainerRuntime: item.Status.NodeInfo.ContainerRuntime,
			Unschedulable:    item.Spec.Unschedulable,
		})
	}
	return nodes
}

func (c *InventoryCollector) collectPods(ctx context.Context) ([]model.PodInfo, bool) {
	var list struct {
		Metadata struct {
			Continue string `json:"continue"`
		} `json:"metadata"`
		Items []struct {
			Metadata struct {
				Name      string `json:"name"`
				Namespace string `json:"namespace"`
			} `json:"metadata"`
			Spec struct {
				NodeName string `json:"nodeName"`
			} `json:"spec"`
			Status struct {
				Phase             string `json:"phase"`
				ContainerStatuses []struct {
					Ready        bool  `json:"ready"`
					RestartCount int32 `json:"restartCount"`
				} `json:"containerStatuses"`
			} `json:"status"`
		} `json:"items"`
	}
	query := url.Values{}
	if c.maxPods > 0 {
		query.Set("limit", strconv.Itoa(c.maxPods))
	}
	if err := c.client.GetJSONQuery(ctx, "/api/v1/pods", query, &list); err != nil {
		log.Printf("collector inventory: pods: %v", err)
		return nil, false
	}
	truncated := list.Metadata.Continue != ""
	if len(list.Items) > c.maxPods {
		list.Items = list.Items[:c.maxPods]
		truncated = true
	}
	pods := make([]model.PodInfo, 0, len(list.Items))
	for _, item := range list.Items {
		var restarts int32
		readyCount := 0
		total := len(item.Status.ContainerStatuses)
		for _, cs := range item.Status.ContainerStatuses {
			restarts += cs.RestartCount
			if cs.Ready {
				readyCount++
			}
		}
		pods = append(pods, model.PodInfo{
			Namespace:    item.Metadata.Namespace,
			Name:         item.Metadata.Name,
			Node:         item.Spec.NodeName,
			Phase:        item.Status.Phase,
			RestartCount: restarts,
			Containers:   total,
			Ready:        total > 0 && readyCount == total,
		})
	}
	return pods, truncated
}

func (c *InventoryCollector) collectNamespaces(ctx context.Context, pods []model.PodInfo) []model.NamespaceInfo {
	var list struct {
		Items []struct {
			Metadata struct {
				Name string `json:"name"`
			} `json:"metadata"`
			Status struct {
				Phase string `json:"phase"`
			} `json:"status"`
		} `json:"items"`
	}
	if err := c.client.GetJSON(ctx, "/api/v1/namespaces", &list); err != nil {
		log.Printf("collector inventory: namespaces: %v", err)
		return nil
	}
	podCounts := map[string]int{}
	for _, pod := range pods {
		podCounts[pod.Namespace]++
	}
	namespaces := make([]model.NamespaceInfo, 0, len(list.Items))
	for _, item := range list.Items {
		namespaces = append(namespaces, model.NamespaceInfo{
			Name:  item.Metadata.Name,
			Phase: item.Status.Phase,
			Pods:  podCounts[item.Metadata.Name],
		})
	}
	return namespaces
}

func (c *InventoryCollector) collectDeployments(ctx context.Context) []model.WorkloadInfo {
	var list struct {
		Items []struct {
			Metadata struct {
				Name      string `json:"name"`
				Namespace string `json:"namespace"`
			} `json:"metadata"`
			Spec struct {
				Replicas *int32 `json:"replicas"`
			} `json:"spec"`
			Status struct {
				ReadyReplicas   int32 `json:"readyReplicas"`
				UpdatedReplicas int32 `json:"updatedReplicas"`
			} `json:"status"`
		} `json:"items"`
	}
	if err := c.client.GetJSON(ctx, "/apis/apps/v1/deployments", &list); err != nil {
		log.Printf("collector inventory: deployments: %v", err)
		return nil
	}
	workloads := make([]model.WorkloadInfo, 0, len(list.Items))
	for _, item := range list.Items {
		desired := int32(1)
		if item.Spec.Replicas != nil {
			desired = *item.Spec.Replicas
		}
		workloads = append(workloads, model.WorkloadInfo{
			Kind:            "deployment",
			Namespace:       item.Metadata.Namespace,
			Name:            item.Metadata.Name,
			ReplicasDesired: desired,
			ReplicasReady:   item.Status.ReadyReplicas,
			ReplicasUpdated: item.Status.UpdatedReplicas,
		})
	}
	return workloads
}

func (c *InventoryCollector) collectStatefulSets(ctx context.Context) []model.WorkloadInfo {
	var list struct {
		Items []struct {
			Metadata struct {
				Name      string `json:"name"`
				Namespace string `json:"namespace"`
			} `json:"metadata"`
			Spec struct {
				Replicas *int32 `json:"replicas"`
			} `json:"spec"`
			Status struct {
				ReadyReplicas   int32 `json:"readyReplicas"`
				UpdatedReplicas int32 `json:"updatedReplicas"`
			} `json:"status"`
		} `json:"items"`
	}
	if err := c.client.GetJSON(ctx, "/apis/apps/v1/statefulsets", &list); err != nil {
		return nil
	}
	workloads := make([]model.WorkloadInfo, 0, len(list.Items))
	for _, item := range list.Items {
		desired := int32(1)
		if item.Spec.Replicas != nil {
			desired = *item.Spec.Replicas
		}
		workloads = append(workloads, model.WorkloadInfo{
			Kind:            "statefulset",
			Namespace:       item.Metadata.Namespace,
			Name:            item.Metadata.Name,
			ReplicasDesired: desired,
			ReplicasReady:   item.Status.ReadyReplicas,
			ReplicasUpdated: item.Status.UpdatedReplicas,
		})
	}
	return workloads
}

func (c *InventoryCollector) collectDaemonSets(ctx context.Context) []model.WorkloadInfo {
	var list struct {
		Items []struct {
			Metadata struct {
				Name      string `json:"name"`
				Namespace string `json:"namespace"`
			} `json:"metadata"`
			Status struct {
				DesiredNumberScheduled int32 `json:"desiredNumberScheduled"`
				NumberReady            int32 `json:"numberReady"`
				UpdatedNumberScheduled int32 `json:"updatedNumberScheduled"`
			} `json:"status"`
		} `json:"items"`
	}
	if err := c.client.GetJSON(ctx, "/apis/apps/v1/daemonsets", &list); err != nil {
		return nil
	}
	workloads := make([]model.WorkloadInfo, 0, len(list.Items))
	for _, item := range list.Items {
		workloads = append(workloads, model.WorkloadInfo{
			Kind:            "daemonset",
			Namespace:       item.Metadata.Namespace,
			Name:            item.Metadata.Name,
			ReplicasDesired: item.Status.DesiredNumberScheduled,
			ReplicasReady:   item.Status.NumberReady,
			ReplicasUpdated: item.Status.UpdatedNumberScheduled,
		})
	}
	return workloads
}

func (c *InventoryCollector) collect(ctx context.Context) model.InventoryReport {
	reqCtx, cancel := context.WithTimeout(ctx, 60*time.Second)
	defer cancel()
	nodes := c.collectNodes(reqCtx)
	pods, truncated := c.collectPods(reqCtx)
	namespaces := c.collectNamespaces(reqCtx, pods)
	workloads := c.collectDeployments(reqCtx)
	workloads = append(workloads, c.collectStatefulSets(reqCtx)...)
	workloads = append(workloads, c.collectDaemonSets(reqCtx)...)
	return model.InventoryReport{
		Ts:         time.Now().UTC(),
		Cluster:    c.cluster,
		Nodes:      nodes,
		Namespaces: namespaces,
		Workloads:  workloads,
		Pods:       pods,
		Truncated:  truncated,
	}
}

func (c *InventoryCollector) Start(ctx context.Context, out chan<- model.Item) error {
	go func() {
		emit := func() {
			report := c.collect(ctx)
			select {
			case out <- report:
			case <-ctx.Done():
				return
			}
		}
		emit()
		ticker := time.NewTicker(c.interval)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				emit()
			}
		}
	}()
	return nil
}
