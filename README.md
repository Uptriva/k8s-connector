# k8s-connector

Bridge a Kubernetes cluster into [Uptriva](https://uptriva.com) without installing an agent on any node, or run it as a lightweight standalone cluster exporter.

A small single-replica deployment that reads the Kubernetes API (pod metrics, inventory, warning events, optionally logs), normalizes everything into one format and pushes it outbound: to Uptriva's ingest, to any HTTP webhook, or to a Prometheus `/metrics` endpoint.

## Why

Uptriva's server agent monitors hosts. Kubernetes clusters are not hosts; nobody installs binaries on nodes, you deploy workloads into the cluster. The connector is that workload: one `kubectl apply`, a read-only service account, telemetry flowing a minute later.

With the prometheus output enabled it is also useful without Uptriva: a compact alternative exporter for pod CPU/memory, workload replica health and warning events.

## What it collects

| Category | Source | Default |
|---|---|---|
| Pod/container CPU + memory | `metrics.k8s.io` API | every 60s |
| Cluster inventory (nodes, namespaces, deployments, statefulsets, daemonsets, pods) | core API | every 5m |
| Warning events | core API | every 30s, deduplicated |
| Pod logs | log streaming with filters | **off** by default, bounded stream count |

Read-only against the API: the RBAC role grants `get`/`list` only. The connector never writes, patches or deletes anything, executes no commands and opens no inbound control channel.

## Deploy into a cluster

```bash
kubectl apply -f deploy/configmap.yaml   # namespace + config
kubectl apply -f deploy/rbac.yaml        # service account + read-only role
```

Create the token secret (get the token from your Uptriva connection hub, connection type *kubernetes*):

```bash
kubectl -n uptriva create secret generic uptriva-k8s-connector \
  --from-literal=UPTRIVA_TOKEN=conn_your_token_here
```

Set your cluster label in the ConfigMap (`cluster.name`) and deploy:

```bash
kubectl apply -f deploy/deployment.yaml
```

Or with kustomize: `kubectl apply -k deploy/`.

## Run outside a cluster

Any machine with a kubeconfig works, which is useful for managed control planes or locked-down clusters:

```bash
cp config.example.yaml config.yaml
# set cluster.kubeconfig: /path/to/kubeconfig
./k8s-connector -config config.yaml
```

Or as a container with the kubeconfig mounted:

```bash
docker run -d --name uptriva-k8s \
  -v ~/.kube/config:/etc/kube/config:ro \
  -v $PWD/config.yaml:/etc/k8s-connector/config.yaml:ro \
  -e UPTRIVA_TOKEN=conn_your_token_here \
  ghcr.io/uptriva/k8s-connector:latest
```

## Self-update

The connector watches its own GitHub releases and updates itself in place: it downloads the binary for its platform, verifies it against the release `checksums.txt`, swaps it atomically next to the running binary (keeping a `.bak` rollback copy) and restarts. If the new binary fails to start twice in a row the previous one is restored automatically.

In the default Kubernetes deployment the binary runs from an `emptyDir` mount so this works with `readOnlyRootFilesystem: true`; the copy survives container restarts, and a fresh pod starts from the image again (then converges forward on the next check). Bare binary installs update directly on disk.

```yaml
update:
  enabled: true        # set false to pin the running version
  interval_hours: 6    # release check cadence
```

## Outputs

Enable any combination; every batch fans out to all enabled outputs.

| Output | What it does |
|---|---|
| `uptriva` | Bulk-ingests metrics, events, logs and inventory. Auth via a scoped `conn_` token: ingest-only, revocable |
| `webhook` | POSTs JSON batches to any HTTP endpoint with custom headers |
| `prometheus` | Serves `/metrics` with pod CPU/memory, restart counts, workload replica health and event counters |

### Prometheus metrics

```
kube_pod_container_cpu_millicores{cluster,namespace,pod,container}
kube_pod_container_memory_bytes{cluster,namespace,pod,container}
kube_pod_container_restarts{cluster,namespace,pod}
kube_workload_replicas_desired{cluster,kind,namespace,name}
kube_workload_replicas_ready{cluster,kind,namespace,name}
kubernetes_events_total{cluster,namespace,reason}
```

Point Grafana at your Prometheus and you have cluster dashboards without any Uptriva involvement.

## Configuration

See `config.example.yaml`. Notable knobs:

- `collect.logs`: off by default. Pod logs are the heaviest data class; enable with `max_streams` bounding concurrency and the exclude filters keeping noise out
- `collect.events.include_normal`: keep it false unless you enjoy noise; warning events are the signal
- `collect.inventory.max_pods`: inventory payload cap for very large clusters

## Security posture

- Read-only RBAC (`get`, `list`): no write verbs exist in the role, and pods/log is the most sensitive grant (only needed when logs are enabled; remove it otherwise)
- Runs as non-root with a read-only root filesystem, all capabilities dropped
- One replica with `Recreate` strategy, so rolling updates never push duplicates
- Token lives in a secret, referenced via env, never in the ConfigMap

## Building

```bash
CGO_ENABLED=0 go build -o k8s-connector ./cmd/connector
```
