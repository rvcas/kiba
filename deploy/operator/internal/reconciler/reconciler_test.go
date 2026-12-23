package reconciler

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"

	"github.com/rvcas/kiba/deploy/operator/internal/api"
	"github.com/rvcas/kiba/deploy/operator/internal/k8s"
)

type mockK8sServer struct {
	mu      sync.Mutex
	objects map[string]map[string]any // full item path -> JSON object
	ready   map[string]int32          // full item path -> readyReplicas
	status  api.KibaClusterStatus
}

func newMockK8sServer(t *testing.T) (*mockK8sServer, *httptest.Server) {
	t.Helper()
	m := &mockK8sServer{
		objects: make(map[string]map[string]any),
		ready:   make(map[string]int32),
	}

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		m.mu.Lock()
		defer m.mu.Unlock()

		w.Header().Set("Content-Type", "application/json")
		p := r.URL.Path

		// Status subresource patch for KibaCluster.
		if strings.HasSuffix(p, "/status") && r.Method == http.MethodPatch {
			var body struct {
				Status api.KibaClusterStatus `json:"status"`
			}
			_ = json.NewDecoder(r.Body).Decode(&body)
			m.status = body.Status
			w.WriteHeader(http.StatusOK)
			_ = json.NewEncoder(w).Encode(body)
			return
		}

		switch r.Method {
		case http.MethodGet:
			obj, ok := m.objects[p]
			if !ok {
				w.WriteHeader(http.StatusNotFound)
				_, _ = w.Write([]byte(`{"kind":"Status","code":404}`))
				return
			}
			// Inject simulated readyReplicas status.
			resp := make(map[string]any, len(obj)+1)
			for k, v := range obj {
				resp[k] = v
			}
			if rdy, has := m.ready[p]; has {
				resp["status"] = map[string]any{"readyReplicas": rdy}
			}
			w.WriteHeader(http.StatusOK)
			_ = json.NewEncoder(w).Encode(resp)

		case http.MethodPost:
			raw, _ := io.ReadAll(r.Body)
			var obj map[string]any
			_ = json.Unmarshal(raw, &obj)
			meta := obj["metadata"].(map[string]any)
			name := meta["name"].(string)
			m.objects[p+"/"+name] = obj
			w.WriteHeader(http.StatusCreated)
			_ = json.NewEncoder(w).Encode(obj)

		case http.MethodPatch:
			raw, _ := io.ReadAll(r.Body)
			var obj map[string]any
			_ = json.Unmarshal(raw, &obj)
			if strings.Contains(p, "/statefulsets/") {
				if spec, ok := obj["spec"].(map[string]any); ok {
					if _, bad := spec["volumeClaimTemplates"]; bad {
						w.WriteHeader(http.StatusUnprocessableEntity)
						_, _ = w.Write([]byte(`{"kind":"Status","code":422,"message":"Forbidden: updates to statefulset spec.volumeClaimTemplates are forbidden"}`))
						return
					}
					if _, bad := spec["serviceName"]; bad {
						w.WriteHeader(http.StatusUnprocessableEntity)
						_, _ = w.Write([]byte(`{"kind":"Status","code":422,"message":"Forbidden: updates to statefulset spec.serviceName are forbidden"}`))
						return
					}
				}
			}
			m.objects[p] = obj
			w.WriteHeader(http.StatusOK)
			_ = json.NewEncoder(w).Encode(obj)

		default:
			w.WriteHeader(http.StatusMethodNotAllowed)
		}
	}))
	return m, srv
}

func TestReconcileClusterCreateReadyAndScale(t *testing.T) {
	mock, srv := newMockK8sServer(t)
	defer srv.Close()

	client := k8s.NewClient(srv.URL, "test-token", srv.Client())
	ctx := context.Background()

	cluster := api.KibaCluster{
		APIVersion: api.APIVersion,
		Kind:       api.Kind,
		Metadata: api.ObjectMeta{
			Name:       "obs",
			Namespace:  "kiba-system",
			UID:        "uid-1234",
			Generation: 1,
		},
		Spec: api.KibaClusterSpec{
			Shards:            3,
			ReplicationFactor: 2,
			Engine: api.EngineSpec{
				FlushInterval:    "15s",
				CompactThreshold: 6,
				Retention:        "14d",
			},
			Gateway: api.GatewaySpec{
				Replicas: 2,
			},
		},
	}

	// 1. Initial reconcile: creates Headless Service, Shard StatefulSet, Gateway Deployment, Gateway Service.
	st, err := ReconcileCluster(ctx, client, cluster)
	if err != nil {
		t.Fatalf("initial ReconcileCluster failed: %v", err)
	}
	if st.Phase != "Pending" || st.DesiredShards != 3 || len(st.ShardEndpoints) != 3 {
		t.Fatalf("unexpected initial status: %+v", st)
	}

	stsPath := "/apis/apps/v1/namespaces/kiba-system/statefulsets/obs-shard"
	gwPath := "/apis/apps/v1/namespaces/kiba-system/deployments/obs-gateway"
	headlessPath := "/api/v1/namespaces/kiba-system/services/obs-shards"
	gwSvcPath := "/api/v1/namespaces/kiba-system/services/obs-gateway"

	for _, mustExist := range []string{stsPath, gwPath, headlessPath, gwSvcPath} {
		if _, ok := mock.objects[mustExist]; !ok {
			t.Fatalf("expected resource %s to be created", mustExist)
		}
	}

	// Verify Shard StatefulSet received lifecycle & retention flags.
	stsArgs := extractContainerArgs(t, mock.objects[stsPath])
	for _, want := range []string{"--flush-interval", "15s", "--compact-threshold", "6", "--retention", "14d"} {
		if !containsArg(stsArgs, want) {
			t.Fatalf("engine args %v missing %q", stsArgs, want)
		}
	}

	// Verify Gateway Deployment received all 3 headless shard DNS endpoints, -rf 2, AND Prometheus annotations!
	gwArgs := extractContainerArgs(t, mock.objects[gwPath])
	want3 := strings.Join(ShardEndpoints("obs", "kiba-system", 3), ",")
	if !containsArg(gwArgs, want3) || !containsArg(gwArgs, "-rf") || !containsArg(gwArgs, "2") {
		t.Fatalf("gateway args %v missing 3-shard DNS list %q or -rf 2", gwArgs, want3)
	}
	gwMeta := mock.objects[gwPath]["spec"].(map[string]any)["template"].(map[string]any)["metadata"].(map[string]any)
	ann := gwMeta["annotations"].(map[string]any)
	if ann["prometheus.io/scrape"] != "true" || ann["prometheus.io/path"] != "/metrics" || ann["prometheus.io/port"] != "8080" {
		t.Fatalf("unexpected gateway Prometheus annotations: %+v", ann)
	}

	// 2. Simulate Pods becoming ready -> reconcile must transition KibaCluster to Phase=Ready
	// and record RebalancedShards=3 WITHOUT triggering rebalance on initial bootstrap!
	origTrigger := TriggerRebalance
	defer func() { TriggerRebalance = origTrigger }()

	var rebCalls int
	var lastURL string
	var failNext bool
	TriggerRebalance = func(_ context.Context, gwURL string) (RebalanceReport, error) {
		rebCalls++
		lastURL = gwURL
		if failNext {
			failNext = false
			return RebalanceReport{}, io.ErrUnexpectedEOF
		}
		return RebalanceReport{
			Status:         "rebalanced",
			ShardsOnline:   5,
			VBucketsCopied: 25,
			RowsCopied:     500,
			RowsPruned:     500,
		}, nil
	}

	mock.mu.Lock()
	mock.ready[stsPath] = 3
	mock.ready[gwPath] = 2
	mock.mu.Unlock()

	st2, err := ReconcileCluster(ctx, client, cluster)
	if err != nil {
		t.Fatalf("ready ReconcileCluster failed: %v", err)
	}
	if st2.Phase != "Ready" || st2.ReadyShards != 3 || st2.ReadyGateways != 2 || st2.RebalancedShards != 3 {
		t.Fatalf("expected Phase=Ready & RebalancedShards=3, got %+v", st2)
	}
	if rebCalls != 0 {
		t.Fatalf("expected 0 rebalance calls on initial boot, got %d", rebCalls)
	}

	// 3. Scale shards 3 -> 5 (carrying forward prior status) -> Degraded while scaling, no rebalance yet!
	cluster.Metadata.Generation = 2
	cluster.Spec.Shards = 5
	cluster.Status = st2
	st3, err := ReconcileCluster(ctx, client, cluster)
	if err != nil {
		t.Fatalf("scale ReconcileCluster failed: %v", err)
	}
	if st3.Phase != "Degraded" || st3.DesiredShards != 5 || len(st3.ShardEndpoints) != 5 || st3.RebalancedShards != 3 {
		t.Fatalf("expected Degraded while scaling 3->5, got %+v", st3)
	}
	if rebCalls != 0 {
		t.Fatalf("expected 0 rebalance calls while shards still scaling, got %d", rebCalls)
	}

	gwArgsScaled := extractContainerArgs(t, mock.objects[gwPath])
	want5 := strings.Join(ShardEndpoints("obs", "kiba-system", 5), ",")
	if !containsArg(gwArgsScaled, want5) {
		t.Fatalf("scaled gateway args %v missing 5-shard DNS list %q", gwArgsScaled, want5)
	}

	// 4. All 5 shards become ready, simulate transient rebalance error -> Phase=Rebalancing & keeps RebalancedShards=3.
	mock.mu.Lock()
	mock.ready[stsPath] = 5
	mock.mu.Unlock()
	failNext = true
	cluster.Status = st3

	st4, err := ReconcileCluster(ctx, client, cluster)
	if err != nil {
		t.Fatalf("rebalance-retry ReconcileCluster failed: %v", err)
	}
	if st4.Phase != "Rebalancing" || st4.RebalancedShards != 3 || rebCalls != 1 {
		t.Fatalf("expected Phase=Rebalancing retry state, got %+v (calls=%d)", st4, rebCalls)
	}

	// 5. Next tick succeeds -> autonomous rebalance completes, updates status, and next tick is idempotent!
	cluster.Status = st4
	st5, err := ReconcileCluster(ctx, client, cluster)
	if err != nil {
		t.Fatalf("autonomous rebalance ReconcileCluster failed: %v", err)
	}
	if st5.Phase != "Ready" || st5.RebalancedShards != 5 || st5.LastRebalanceTime == "" ||
		st5.LastRebalanceSummary != "vbuckets=25 rows_copied=500 rows_pruned=500" {
		t.Fatalf("expected completed autonomous rebalance status, got %+v", st5)
	}
	wantURL := "http://obs-gateway.kiba-system.svc.cluster.local:8080"
	if lastURL != wantURL {
		t.Fatalf("expected TriggerRebalance URL %q, got %q", wantURL, lastURL)
	}

	cluster.Status = st5
	st6, err := ReconcileCluster(ctx, client, cluster)
	if err != nil || st6.Phase != "Ready" || rebCalls != 2 {
		t.Fatalf("expected idempotent reconcile with no extra rebalance call, got st=%+v err=%v calls=%d", st6, err, rebCalls)
	}
}

func extractContainerArgs(t *testing.T, deploy map[string]any) []string {
	t.Helper()
	spec := deploy["spec"].(map[string]any)
	tmpl := spec["template"].(map[string]any)
	pspec := tmpl["spec"].(map[string]any)
	containers := pspec["containers"].([]any)
	c0 := containers[0].(map[string]any)
	rawArgs := c0["args"].([]any)
	out := make([]string, len(rawArgs))
	for i, a := range rawArgs {
		out[i] = a.(string)
	}
	return out
}

func containsArg(args []string, want string) bool {
	for _, a := range args {
		if a == want {
			return true
		}
	}
	return false
}
