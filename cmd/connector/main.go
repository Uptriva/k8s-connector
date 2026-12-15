package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/uptriva/k8s-connector/internal/collector"
	"github.com/uptriva/k8s-connector/internal/config"
	"github.com/uptriva/k8s-connector/internal/kube"
	"github.com/uptriva/k8s-connector/internal/model"
	"github.com/uptriva/k8s-connector/internal/output"
	"github.com/uptriva/k8s-connector/internal/pipeline"
	"github.com/uptriva/k8s-connector/internal/updater"
)

var version = "dev"

type Collector interface {
	Name() string
	Start(ctx context.Context, out chan<- model.Item) error
}

func main() {
	cfgPath := flag.String("config", "config.yaml", "path to config file")
	showVersion := flag.Bool("version", false, "print version and exit")
	flag.Parse()

	if *showVersion {
		fmt.Printf("k8s-connector %s\n", version)
		os.Exit(0)
	}

	updater.CheckPendingUpdate()

	cfg, err := config.Load(*cfgPath)
	if err != nil {
		log.Fatalf("config: %v", err)
	}

	client, err := kube.Load(cfg.Cluster.Kubeconfig)
	if err != nil {
		log.Fatalf("kubernetes client: %v", err)
	}
	log.Printf("kubernetes api: %s (cluster label %q)", client.Server(), cfg.Cluster.Name)

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	var outputs []pipeline.Output
	if cfg.Outputs.Uptriva.Enabled {
		if cfg.Outputs.Uptriva.Endpoint == "" || cfg.Outputs.Uptriva.Token == "" {
			log.Fatal("outputs.uptriva requires endpoint and token")
		}
		uptrivaOut, err := output.NewUptrivaOutput(cfg.Outputs.Uptriva, cfg.Cluster.Name)
		if err != nil {
			log.Fatalf("outputs.uptriva: %v", err)
		}
		outputs = append(outputs, uptrivaOut)
		log.Printf("output uptriva -> %s", cfg.Outputs.Uptriva.Endpoint)
	}
	if cfg.Outputs.Webhook.Enabled {
		if cfg.Outputs.Webhook.URL == "" {
			log.Fatal("outputs.webhook requires url")
		}
		outputs = append(outputs, output.NewWebhookOutput(cfg.Outputs.Webhook))
		log.Printf("output webhook -> %s", cfg.Outputs.Webhook.URL)
	}
	var promOut *output.PrometheusOutput
	if cfg.Outputs.Prometheus.Enabled {
		promOut = output.NewPrometheusOutput(cfg.Outputs.Prometheus, cfg.Cluster.Name)
		outputs = append(outputs, promOut)
	}
	if len(outputs) == 0 {
		log.Fatal("no outputs enabled")
	}

	pipe := pipeline.New(cfg.Batch.Size, cfg.FlushInterval(), outputs...)

	var collectors []Collector
	if cfg.Collect.Metrics.Enabled {
		collectors = append(collectors, collector.NewMetricsCollector(client, time.Duration(cfg.Collect.Metrics.IntervalSeconds)*time.Second))
	}
	if cfg.Collect.Inventory.Enabled {
		collectors = append(collectors, collector.NewInventoryCollector(client, cfg.Cluster.Name, time.Duration(cfg.Collect.Inventory.IntervalSeconds)*time.Second, cfg.Collect.Inventory.MaxPods))
	}
	if cfg.Collect.Events.Enabled {
		collectors = append(collectors, collector.NewEventsCollector(client, cfg.Cluster.Name, time.Duration(cfg.Collect.Events.IntervalSeconds)*time.Second, cfg.Collect.Events.IncludeNormal))
	}
	if cfg.Collect.Logs.Enabled {
		filter := collector.NewLogFilter(cfg.Collect.Logs.ExcludeNamespaces, cfg.Collect.Logs.ExcludePods, cfg.Collect.Logs.ExcludeContainers, cfg.Collect.Logs.ExcludeMessages)
		collectors = append(collectors, collector.NewLogsCollector(client, cfg.Cluster.Name, cfg.Collect.Logs.MaxStreams, filter))
	}
	if len(collectors) == 0 {
		log.Fatal("no collectors enabled")
	}
	for _, c := range collectors {
		if err := c.Start(ctx, pipe.In()); err != nil {
			log.Fatalf("collector %s: %v", c.Name(), err)
		}
	}
	if promOut != nil {
		promOut.Start(ctx)
	}

	updater.Start(ctx, updater.Config{
		Enabled:       cfg.Update.Enabled != nil && *cfg.Update.Enabled,
		Repo:          cfg.Update.Repo,
		BinaryName:    "k8s-connector",
		IntervalHours: cfg.Update.IntervalHours,
	}, version)
	updater.ConfirmUpdate()

	log.Printf("k8s-connector %s running (%d collectors, %d outputs)", version, len(collectors), len(outputs))
	pipe.Run(ctx)
	log.Printf("shutdown complete")
}
