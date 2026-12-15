package collector

import (
	"context"
	"log"
	"net/url"
	"sort"
	"strconv"
	"strings"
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
				Name   string            `json:"name"`
				Labels map[string]string `json:"labels"`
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
		roles := []string{}
		for label := range item.Metadata.Labels {
			if strings.HasPrefix(label, "kubernetes.io/role/") {
				roles = append(roles, strings.TrimPrefix(label, "kubernetes.io/role/"))
			}
			if strings.HasPrefix(label, "node-role.kubernetes.io/") {
				role := strings.TrimPrefix(label, "node-role.kubernetes.io/")
				if role != "" {
					roles = append(roles, role)
				}
			}
		}
		sort.Strings(roles)
		nodes = append(nodes, model.NodeInfo{
			Name:             item.Metadata.Name,
			Ready:            ready,
			Roles:            strings.Join(roles, ","),
			KubeletVersion:   item.Status.NodeInfo.KubeletVersion,
			OSImage:          item.Status.NodeInfo.OSImage,
			Architecture:     item.Status.NodeInfo.Architecture,
			ContainerRuntime: item.Status.NodeInfo.ContainerRuntime,
			Unschedulable:    item.Spec.Unschedulable,
		})
	}
	return nodes
}

type podContainerSpec struct {
	Name  string `json:"name"`
	Image string `json:"image"`
}

type podContainerStatus struct {
	Name         string `json:"name"`
	Image        string `json:"image"`
	Ready        bool   `json:"ready"`
	RestartCount int32  `json:"restartCount"`
	State        struct {
		Running *struct{} `json:"running"`
		Waiting *struct {
			Reason string `json:"reason"`
		} `json:"waiting"`
		Terminated *struct {
			Reason string `json:"reason"`
		} `json:"terminated"`
	} `json:"state"`
}

type podItem struct {
	Metadata struct {
		Name      string            `json:"name"`
		Namespace string            `json:"namespace"`
		Labels    map[string]string `json:"labels"`
	} `json:"metadata"`
	Spec struct {
		NodeName   string             `json:"nodeName"`
		Containers []podContainerSpec `json:"containers"`
	} `json:"spec"`
	Status struct {
		Phase             string               `json:"phase"`
		ContainerStatuses []podContainerStatus `json:"containerStatuses"`
	} `json:"status"`
}

type podMetricKey struct {
	namespace string
	pod       string
	container string
}

type podUsage struct {
	cpuMilli   float64
	memoryByte uint64
}

func containerState(cs podContainerStatus) (string, string) {
	switch {
	case cs.State.Running != nil:
		return "running", ""
	case cs.State.Waiting != nil:
		return "waiting", cs.State.Waiting.Reason
	case cs.State.Terminated != nil:
		return "terminated", cs.State.Terminated.Reason
	}
	return "unknown", ""
}

func mergeContainerDetails(specs []podContainerSpec, statuses []podContainerStatus, usage map[podMetricKey]podUsage, namespace, pod string) []model.ContainerInfo {
	byName := map[string]podContainerStatus{}
	for _, cs := range statuses {
		byName[cs.Name] = cs
	}
	names := []string{}
	seen := map[string]bool{}
	for _, spec := range specs {
		if !seen[spec.Name] {
			names = append(names, spec.Name)
			seen[spec.Name] = true
		}
	}
	for _, cs := range statuses {
		if !seen[cs.Name] {
			names = append(names, cs.Name)
			seen[cs.Name] = true
		}
	}
	out := make([]model.ContainerInfo, 0, len(names))
	specByName := map[string]podContainerSpec{}
	for _, spec := range specs {
		specByName[spec.Name] = spec
	}
	for _, name := range names {
		cs, hasStatus := byName[name]
		spec := specByName[name]
		image := cs.Image
		if image == "" {
			image = spec.Image
		}
		state, reason := "unknown", ""
		restarts := int32(0)
		ready := false
		if hasStatus {
			state, reason = containerState(cs)
			restarts = cs.RestartCount
			ready = cs.Ready
		}
		info := model.ContainerInfo{
			Name:         name,
			Image:        image,
			State:        state,
			StateReason:  reason,
			Ready:        ready,
			RestartCount: restarts,
		}
		if u, ok := usage[podMetricKey{namespace, pod, name}]; ok {
			info.CPUMilli = u.cpuMilli
			info.MemoryBytes = u.memoryByte
		}
		out = append(out, info)
	}
	return out
}

func podAggregateState(phase string, details []model.ContainerInfo) string {
	worst := ""
	for _, d := range details {
		if d.State == "waiting" && d.StateReason != "" {
			switch d.StateReason {
			case "CrashLoopBackOff", "Error", "ImagePullBackOff", "ErrImagePull", "CreateContainerError", "OOMKilled":
				return "failed"
			}
			if worst == "" {
				worst = "pending"
			}
		}
		if d.State == "terminated" && worst == "" {
			worst = "terminated"
		}
	}
	if worst != "" {
		return worst
	}
	switch phase {
	case "Running":
		return "running"
	case "Succeeded":
		return "succeeded"
	case "Failed":
		return "failed"
	case "Pending":
		return "pending"
	}
	return "unknown"
}

func (c *InventoryCollector) collectPodMetrics(ctx context.Context) map[podMetricKey]podUsage {
	var list struct {
		Items []struct {
			Metadata struct {
				Name      string `json:"name"`
				Namespace string `json:"namespace"`
			} `json:"metadata"`
			Containers []struct {
				Name  string `json:"name"`
				Usage struct {
					CPU    string `json:"cpu"`
					Memory string `json:"memory"`
				} `json:"usage"`
			} `json:"containers"`
		} `json:"items"`
	}
	if err := c.client.GetJSON(ctx, "/apis/metrics.k8s.io/v1beta1/pods", &list); err != nil {
		log.Printf("collector inventory: pod metrics: %v", err)
		return nil
	}
	usage := map[podMetricKey]podUsage{}
	for _, item := range list.Items {
		for _, container := range item.Containers {
			usage[podMetricKey{item.Metadata.Namespace, item.Metadata.Name, container.Name}] = podUsage{
				cpuMilli:   kube.ParseCPUMilli(container.Usage.CPU),
				memoryByte: kube.ParseMemoryBytes(container.Usage.Memory),
			}
		}
	}
	return usage
}

func (c *InventoryCollector) collectPods(ctx context.Context, usage map[podMetricKey]podUsage) ([]podItem, []model.PodInfo, bool) {
	var list struct {
		Metadata struct {
			Continue string `json:"continue"`
		} `json:"metadata"`
		Items []podItem `json:"items"`
	}
	query := url.Values{}
	if c.maxPods > 0 {
		query.Set("limit", strconv.Itoa(c.maxPods))
	}
	if err := c.client.GetJSONQuery(ctx, "/api/v1/pods", query, &list); err != nil {
		log.Printf("collector inventory: pods: %v", err)
		return nil, nil, false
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
		details := mergeContainerDetails(item.Spec.Containers, item.Status.ContainerStatuses, usage, item.Metadata.Namespace, item.Metadata.Name)
		info := model.PodInfo{
			Namespace:        item.Metadata.Namespace,
			Name:             item.Metadata.Name,
			Node:             item.Spec.NodeName,
			Phase:            item.Status.Phase,
			RestartCount:     restarts,
			Containers:       total,
			Ready:            total > 0 && readyCount == total,
			ContainerDetails: details,
			State:            podAggregateState(item.Status.Phase, details),
		}
		for _, d := range details {
			info.CPUMilli += d.CPUMilli
			info.MemoryBytes += d.MemoryBytes
			if info.Image == "" && d.Image != "" {
				info.Image = d.Image
			}
		}
		pods = append(pods, info)
	}
	return list.Items, pods, truncated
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

type workloadItem struct {
	Metadata struct {
		Name      string `json:"name"`
		Namespace string `json:"namespace"`
	} `json:"metadata"`
	Spec struct {
		Replicas *int32 `json:"replicas"`
		Selector struct {
			MatchLabels map[string]string `json:"matchLabels"`
		} `json:"selector"`
		Template struct {
			Spec struct {
				Containers []podContainerSpec `json:"containers"`
			} `json:"spec"`
		} `json:"template"`
	} `json:"spec"`
	Status struct {
		ReadyReplicas          int32 `json:"readyReplicas"`
		UpdatedReplicas        int32 `json:"updatedReplicas"`
		DesiredNumberScheduled int32 `json:"desiredNumberScheduled"`
		NumberReady            int32 `json:"numberReady"`
		UpdatedNumberScheduled int32 `json:"updatedNumberScheduled"`
	} `json:"status"`
}

func matchesSelector(podLabels, selector map[string]string) bool {
	if len(selector) == 0 {
		return false
	}
	for k, v := range selector {
		if podLabels[k] != v {
			return false
		}
	}
	return true
}

func buildWorkloadInfo(kind string, item workloadItem, allPods []podItem, usage map[podMetricKey]podUsage) model.WorkloadInfo {
	desired := int32(1)
	ready := item.Status.ReadyReplicas
	updated := item.Status.UpdatedReplicas
	if kind == "daemonset" {
		desired = item.Status.DesiredNumberScheduled
		ready = item.Status.NumberReady
		updated = item.Status.UpdatedNumberScheduled
	} else if item.Spec.Replicas != nil {
		desired = *item.Spec.Replicas
	}
	images := []string{}
	for _, container := range item.Spec.Template.Spec.Containers {
		if container.Image != "" {
			images = append(images, container.Image)
		}
	}
	primary := ""
	if len(images) > 0 {
		primary = images[0]
	}

	aggContainers := map[string]*model.ContainerInfo{}
	order := []string{}
	podCount := 0
	var cpuSum float64
	var memSum uint64
	worstPodState := ""
	for _, pod := range allPods {
		if pod.Metadata.Namespace != item.Metadata.Namespace {
			continue
		}
		if !matchesSelector(pod.Metadata.Labels, item.Spec.Selector.MatchLabels) {
			continue
		}
		podCount++
		details := mergeContainerDetails(pod.Spec.Containers, pod.Status.ContainerStatuses, usage, pod.Metadata.Namespace, pod.Metadata.Name)
		podState := podAggregateState(pod.Status.Phase, details)
		if podState == "failed" {
			worstPodState = "failed"
		} else if (podState == "pending" || podState == "terminated") && worstPodState == "" {
			worstPodState = podState
		}
		for _, d := range details {
			cpuSum += d.CPUMilli
			memSum += d.MemoryBytes
			agg, ok := aggContainers[d.Name]
			if !ok {
				initial := model.ContainerInfo{Name: d.Name, Image: d.Image}
				agg = &initial
				aggContainers[d.Name] = agg
				order = append(order, d.Name)
			}
			if agg.Image == "" {
				agg.Image = d.Image
			}
			agg.CPUMilli += d.CPUMilli
			agg.MemoryBytes += d.MemoryBytes
			agg.RestartCount += d.RestartCount
		}
	}

	containers := make([]model.ContainerInfo, 0, len(order))
	for _, name := range order {
		containers = append(containers, *aggContainers[name])
	}

	state := "running"
	switch {
	case desired == 0:
		state = "scaled-to-zero"
	case worstPodState == "failed":
		state = "failed"
	case ready == 0:
		state = "pending"
	case ready < desired:
		state = "degraded"
	}

	return model.WorkloadInfo{
		Kind:            kind,
		Namespace:       item.Metadata.Namespace,
		Name:            item.Metadata.Name,
		ReplicasDesired: desired,
		ReplicasReady:   ready,
		ReplicasUpdated: updated,
		Desired:         desired,
		Ready:           ready,
		Image:           primary,
		Images:          images,
		State:           state,
		PodCount:        podCount,
		CPUMilli:        cpuSum,
		MemoryBytes:     memSum,
		Containers:      containers,
	}
}

func (c *InventoryCollector) collectDeployments(ctx context.Context, allPods []podItem, usage map[podMetricKey]podUsage) []model.WorkloadInfo {
	var list struct {
		Items []workloadItem `json:"items"`
	}
	if err := c.client.GetJSON(ctx, "/apis/apps/v1/deployments", &list); err != nil {
		log.Printf("collector inventory: deployments: %v", err)
		return nil
	}
	workloads := make([]model.WorkloadInfo, 0, len(list.Items))
	for _, item := range list.Items {
		workloads = append(workloads, buildWorkloadInfo("deployment", item, allPods, usage))
	}
	return workloads
}

func (c *InventoryCollector) collectStatefulSets(ctx context.Context, allPods []podItem, usage map[podMetricKey]podUsage) []model.WorkloadInfo {
	var list struct {
		Items []workloadItem `json:"items"`
	}
	if err := c.client.GetJSON(ctx, "/apis/apps/v1/statefulsets", &list); err != nil {
		return nil
	}
	workloads := make([]model.WorkloadInfo, 0, len(list.Items))
	for _, item := range list.Items {
		workloads = append(workloads, buildWorkloadInfo("statefulset", item, allPods, usage))
	}
	return workloads
}

func (c *InventoryCollector) collectDaemonSets(ctx context.Context, allPods []podItem, usage map[podMetricKey]podUsage) []model.WorkloadInfo {
	var list struct {
		Items []workloadItem `json:"items"`
	}
	if err := c.client.GetJSON(ctx, "/apis/apps/v1/daemonsets", &list); err != nil {
		return nil
	}
	workloads := make([]model.WorkloadInfo, 0, len(list.Items))
	for _, item := range list.Items {
		workloads = append(workloads, buildWorkloadInfo("daemonset", item, allPods, usage))
	}
	return workloads
}

func (c *InventoryCollector) collect(ctx context.Context) model.InventoryReport {
	reqCtx, cancel := context.WithTimeout(ctx, 60*time.Second)
	defer cancel()
	nodes := c.collectNodes(reqCtx)
	usage := c.collectPodMetrics(reqCtx)
	rawPods, pods, truncated := c.collectPods(reqCtx, usage)
	namespaces := c.collectNamespaces(reqCtx, pods)
	workloads := c.collectDeployments(reqCtx, rawPods, usage)
	workloads = append(workloads, c.collectStatefulSets(reqCtx, rawPods, usage)...)
	workloads = append(workloads, c.collectDaemonSets(reqCtx, rawPods, usage)...)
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
