package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"net/http"
	"os/signal"
	"syscall"
	"time"

	"github.com/rvcas/kiba/deploy/operator/internal/k8s"
	"github.com/rvcas/kiba/deploy/operator/internal/reconciler"
)

func main() {
	apiServer := flag.String("apiserver", "", "Optional Kubernetes API server URL (defaults to in-cluster ServiceAccount config)")
	token := flag.String("token", "", "Optional bearer token when using -apiserver")
	namespace := flag.String("namespace", "", "Namespace to watch (empty = all namespaces)")
	resync := flag.Duration("resync", 10*time.Second, "Reconciliation interval")
	healthAddr := flag.String("health-addr", ":8081", "Operator health probe HTTP listen address")
	flag.Parse()

	var client *k8s.Client
	var err error
	if *apiServer != "" {
		client = k8s.NewClient(*apiServer, *token, nil)
	} else {
		client, err = k8s.NewInClusterClient()
		if err != nil {
			log.Fatalf("kiba-operator init failed: %v", err)
		}
	}

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	// Health & readiness HTTP probes for the operator Pod itself.
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) {
		_, _ = fmt.Fprintln(w, "ok")
	})
	mux.HandleFunc("GET /readyz", func(w http.ResponseWriter, _ *http.Request) {
		if !client.AuthHealthy() {
			http.Error(w, "serviceaccount auth unhealthy", http.StatusServiceUnavailable)
			return
		}
		_, _ = fmt.Fprintln(w, "ok")
	})
	healthSrv := &http.Server{
		Addr:              *healthAddr,
		Handler:           mux,
		ReadHeaderTimeout: 5 * time.Second,
	}
	go func() {
		log.Printf("kiba-operator probes listening on %s", *healthAddr)
		if err := healthSrv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			log.Fatalf("health server error: %v", err)
		}
	}()

	reconcileOnce := func() {
		listCtx, listCancel := context.WithTimeout(ctx, 30*time.Second)
		clusters, err := client.ListKibaClusters(listCtx, *namespace)
		listCancel()
		if err != nil {
			log.Printf("list KibaClusters error: %v", err)
			return
		}
		for _, cl := range clusters {
			rCtx, rCancel := context.WithTimeout(ctx, 2*time.Minute)
			st, err := reconciler.ReconcileCluster(rCtx, client, cl)
			rCancel()
			if err != nil {
				log.Printf("reconcile %s/%s failed: %v", cl.Metadata.Namespace, cl.Metadata.Name, err)
				continue
			}
			log.Printf("reconciled %s/%s -> phase=%s shards=%d/%d gateways=%d/%d rebalanced=%d msg=%q",
				cl.Metadata.Namespace, cl.Metadata.Name, st.Phase,
				st.ReadyShards, st.DesiredShards, st.ReadyGateways, st.DesiredGateways,
				st.RebalancedShards, st.Message)
		}
	}

	log.Printf("kiba-operator started | namespace=%q | resync=%s", *namespace, *resync)
	reconcileOnce()

	ticker := time.NewTicker(*resync)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			log.Printf("kiba-operator shutting down")
			shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			_ = healthSrv.Shutdown(shutdownCtx)
			return
		case <-ticker.C:
			reconcileOnce()
		}
	}
}
