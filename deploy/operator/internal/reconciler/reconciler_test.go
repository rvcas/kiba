package reconciler

import (
	"context"
	"slices"
	"strings"
	"testing"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	"github.com/rvcas/kiba/deploy/operator/internal/api"
)

func testScheme(t *testing.T) *runtime.Scheme {
	t.Helper()
	s := runtime.NewScheme()
	if err := clientgoscheme.AddToScheme(s); err != nil {
		t.Fatalf("clientgoscheme: %v", err)
	}
	if err := api.AddToScheme(s); err != nil {
		t.Fatalf("api scheme: %v", err)
	}
	return s
}

func markWorkloadsReady(t *testing.T, ctx context.Context, r *KibaClusterReconciler, ns, name string, shards, gateways int32) {
	t.Helper()
	var sts appsv1.StatefulSet
	if err := r.Get(ctx, types.NamespacedName{Namespace: ns, Name: name + "-shard"}, &sts); err != nil {
		t.Fatalf("get sts: %v", err)
	}
	sts.Status.Replicas = shards
	sts.Status.ReadyReplicas = shards
	sts.Status.UpdatedReplicas = shards
	sts.Status.AvailableReplicas = shards
	sts.Status.ObservedGeneration = sts.Generation
	if err := r.Status().Update(ctx, &sts); err != nil {
		t.Fatalf("update sts status: %v", err)
	}

	var gw appsv1.Deployment
	if err := r.Get(ctx, types.NamespacedName{Namespace: ns, Name: name + "-gateway"}, &gw); err != nil {
		t.Fatalf("get gw: %v", err)
	}
	gw.Status.Replicas = gateways
	gw.Status.ReadyReplicas = gateways
	gw.Status.UpdatedReplicas = gateways
	gw.Status.AvailableReplicas = gateways
	gw.Status.ObservedGeneration = gw.Generation
	if err := r.Status().Update(ctx, &gw); err != nil {
		t.Fatalf("update gw status: %v", err)
	}
}

func TestReconcileLifecycleScaleOutDrainAndRF(t *testing.T) {
	ctx := context.Background()
	scheme := testScheme(t)

	zero := int32(0)
	cluster := &api.KibaCluster{
		ObjectMeta: metav1.ObjectMeta{
			Name:       "obs",
			Namespace:  "kiba-sys",
			UID:        "uid-12345",
			Generation: 1,
		},
		Spec: api.KibaClusterSpec{
			Shards:            2,
			ReplicationFactor: 1,
			Engine: api.EngineSpec{
				CompactThreshold: &zero,
			},
			Gateway: api.GatewaySpec{
				Replicas: 2,
				Port:     8080,
				GRPCPort: 4317,
			},
		},
	}

	cl := fake.NewClientBuilder().
		WithScheme(scheme).
		WithObjects(cluster).
		WithStatusSubresource(cluster).
		Build()

	r := &KibaClusterReconciler{Client: cl, Scheme: scheme, ResyncInterval: 10 * time.Second}
	key := types.NamespacedName{Namespace: "kiba-sys", Name: "obs"}
	req := ctrl.Request{NamespacedName: key}

	origReb := TriggerRebalance
	origDrain := TriggerDrain
	defer func() {
		TriggerRebalance = origReb
		TriggerDrain = origDrain
	}()

	var rebCalls int
	rebShardsOnline := 2
	TriggerRebalance = func(_ context.Context, _ string) (RebalanceReport, error) {
		rebCalls++
		return RebalanceReport{Status: "rebalanced", ShardsOnline: rebShardsOnline, VBucketsCopied: 16, RowsCopied: 1200, RowsPruned: 400}, nil
	}
	var drainCalls int
	var lastDrainTarget int
	TriggerDrain = func(_ context.Context, _ string, target int) (DrainReport, error) {
		drainCalls++
		lastDrainTarget = target
		return DrainReport{Status: "drained", TargetShards: target, RowsCopied: 500, RowsPruned: 500}, nil
	}

	// 1. Initial reconcile creates resources -> Pending.
	res, err := r.Reconcile(ctx, req)
	if err != nil {
		t.Fatalf("initial reconcile: %v", err)
	}
	if res.RequeueAfter <= 0 {
		t.Fatalf("expected requeue while Pending")
	}

	var got api.KibaCluster
	if err := cl.Get(ctx, key, &got); err != nil {
		t.Fatalf("get cluster: %v", err)
	}
	if got.Status.Phase != "Pending" {
		t.Fatalf("phase=%q, want Pending", got.Status.Phase)
	}

	// Verify CompactThreshold=0 preserved in StatefulSet args and OwnerRef set.
	var sts appsv1.StatefulSet
	if err := cl.Get(ctx, types.NamespacedName{Namespace: "kiba-sys", Name: "obs-shard"}, &sts); err != nil {
		t.Fatalf("get sts: %v", err)
	}
	args := sts.Spec.Template.Spec.Containers[0].Args
	idx := slices.Index(args, "--compact-threshold")
	if idx < 0 || idx+1 >= len(args) || args[idx+1] != "0" {
		t.Fatalf("expected --compact-threshold 0 in sts args, got %v", args)
	}
	if len(sts.OwnerReferences) != 1 || sts.OwnerReferences[0].Name != "obs" {
		t.Fatalf("expected controller ownerReference on sts, got %+v", sts.OwnerReferences)
	}

	// Verify Gateway Deployment & Service expose both HTTP (8080) and OTLP/gRPC (4317).
	var gwSvc corev1.Service
	if err := cl.Get(ctx, types.NamespacedName{Namespace: "kiba-sys", Name: "obs-gateway"}, &gwSvc); err != nil {
		t.Fatalf("get gw svc: %v", err)
	}
	if len(gwSvc.Spec.Ports) != 2 || gwSvc.Spec.Ports[0].Port != 8080 || gwSvc.Spec.Ports[1].Port != 4317 {
		t.Fatalf("unexpected gateway service ports: %+v", gwSvc.Spec.Ports)
	}
	var gwDep appsv1.Deployment
	if err := cl.Get(ctx, types.NamespacedName{Namespace: "kiba-sys", Name: "obs-gateway"}, &gwDep); err != nil {
		t.Fatalf("get gw deploy: %v", err)
	}
	gwArgs := strings.Join(gwDep.Spec.Template.Spec.Containers[0].Args, " ")
	if !strings.Contains(gwArgs, "-grpc-addr :4317") {
		t.Fatalf("expected -grpc-addr :4317 in gateway args, got %q", gwArgs)
	}

	// 2. Mark ready -> baseline Ready without rebalancing.
	markWorkloadsReady(t, ctx, r, "kiba-sys", "obs", 2, 2)
	if _, err := r.Reconcile(ctx, req); err != nil {
		t.Fatalf("ready reconcile: %v", err)
	}
	_ = cl.Get(ctx, key, &got)
	if got.Status.Phase != "Ready" || got.Status.RebalancedShards != 2 || got.Status.RebalancedReplicationFactor != 1 {
		t.Fatalf("unexpected baseline status: %+v", got.Status)
	}
	if rebCalls != 0 {
		t.Fatalf("baseline convergence must not trigger rebalance, got %d", rebCalls)
	}

	// 3. Scale out 2 -> 3: stale gateway ShardsOnline=2 stays Rebalancing.
	got.Spec.Shards = 3
	if err := cl.Update(ctx, &got); err != nil {
		t.Fatalf("scale out update: %v", err)
	}
	markWorkloadsReady(t, ctx, r, "kiba-sys", "obs", 3, 2)
	if _, err := r.Reconcile(ctx, req); err != nil {
		t.Fatalf("scale out stale gw reconcile: %v", err)
	}
	_ = cl.Get(ctx, key, &got)
	if got.Status.Phase != "Rebalancing" {
		t.Fatalf("expected Rebalancing when gateway reports 2 shards, got %+v", got.Status)
	}

	// Gateway observes 3 shards -> completes rebalance -> Ready.
	rebShardsOnline = 3
	if _, err := r.Reconcile(ctx, req); err != nil {
		t.Fatalf("scale out complete reconcile: %v", err)
	}
	_ = cl.Get(ctx, key, &got)
	if got.Status.Phase != "Ready" || got.Status.RebalancedShards != 3 {
		t.Fatalf("expected Ready/rebalanced=3, got %+v", got.Status)
	}

	// 4. RF change 1 -> 2 triggers rebalance.
	prevReb := rebCalls
	got.Spec.ReplicationFactor = 2
	if err := cl.Update(ctx, &got); err != nil {
		t.Fatalf("rf update: %v", err)
	}
	if _, err := r.Reconcile(ctx, req); err != nil {
		t.Fatalf("rf reconcile: %v", err)
	}
	_ = cl.Get(ctx, key, &got)
	if rebCalls != prevReb+1 || got.Status.RebalancedReplicationFactor != 2 {
		t.Fatalf("expected RF rebalance, calls=%d/%d status=%+v", rebCalls, prevReb+1, got.Status)
	}

	// 5. Scale down 3 -> 2: Phase 1 keeps StatefulSet at 3 and calls TriggerDrain.
	got.Spec.Shards = 2
	if err := cl.Update(ctx, &got); err != nil {
		t.Fatalf("scale down update: %v", err)
	}
	if _, err := r.Reconcile(ctx, req); err != nil {
		t.Fatalf("scale down phase1 reconcile: %v", err)
	}
	if err := cl.Get(ctx, types.NamespacedName{Namespace: "kiba-sys", Name: "obs-shard"}, &sts); err != nil {
		t.Fatalf("get sts after drain phase1: %v", err)
	}
	if *sts.Spec.Replicas != 3 {
		t.Fatalf("statefulset must stay at 3 during drain, got %d", *sts.Spec.Replicas)
	}
	if drainCalls != 1 || lastDrainTarget != 2 {
		t.Fatalf("expected 1 drain call for target=2, got calls=%d target=%d", drainCalls, lastDrainTarget)
	}
	_ = cl.Get(ctx, key, &got)
	if got.Status.Phase != "Draining" || got.Status.RebalancedShards != 2 {
		t.Fatalf("unexpected drain phase1 status: %+v", got.Status)
	}

	// Phase 2 shrinks StatefulSet to 2.
	if _, err := r.Reconcile(ctx, req); err != nil {
		t.Fatalf("scale down phase2 reconcile: %v", err)
	}
	if err := cl.Get(ctx, types.NamespacedName{Namespace: "kiba-sys", Name: "obs-shard"}, &sts); err != nil {
		t.Fatalf("get sts after drain phase2: %v", err)
	}
	if *sts.Spec.Replicas != 2 {
		t.Fatalf("expected statefulset shrunk to 2 after drain, got %d", *sts.Spec.Replicas)
	}
}
