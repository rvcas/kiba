package reconciler

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"

	"github.com/rvcas/kiba/deploy/operator/internal/api"
	"github.com/rvcas/kiba/deploy/operator/internal/k8s"
)

const (
	shardPort = 9100
)

// RebalanceReport mirrors kiba-gateway's POST /v1/admin/rebalance JSON response.
type RebalanceReport struct {
	Status         string `json:"status"`
	ShardsOnline   int    `json:"shards_online"`
	VBucketsCopied int    `json:"vbuckets_copied"`
	RowsCopied     uint64 `json:"rows_copied"`
	RowsPruned     uint64 `json:"rows_pruned"`
}

// DrainReport mirrors kiba-gateway's POST /v1/admin/drain JSON response.
type DrainReport struct {
	Status       string `json:"status"`
	TargetShards int    `json:"target_shards"`
	RowsCopied   uint64 `json:"rows_copied"`
	RowsPruned   uint64 `json:"rows_pruned"`
}

// TriggerRebalance calls a cluster's Gateway Service to migrate virtual buckets after scale transitions.
// Exposed as a package variable so unit tests can inject a stub without live DNS.
var TriggerRebalance = defaultTriggerRebalance

// TriggerDrain calls a cluster's Gateway Service to drain departing shards before scale-down.
// Exposed as a package variable so unit tests can inject a stub without live DNS.
var TriggerDrain = defaultTriggerDrain

func defaultTriggerRebalance(ctx context.Context, gatewayBaseURL string) (RebalanceReport, error) {
	url := strings.TrimRight(gatewayBaseURL, "/") + "/v1/admin/rebalance"
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, url, nil)
	if err != nil {
		return RebalanceReport{}, err
	}
	hc := &http.Client{Timeout: 5 * time.Minute}
	resp, err := hc.Do(req)
	if err != nil {
		return RebalanceReport{}, err
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	if err != nil {
		return RebalanceReport{}, err
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return RebalanceReport{}, fmt.Errorf("rebalance HTTP %d: %s", resp.StatusCode, strings.TrimSpace(string(body)))
	}
	var rep RebalanceReport
	if err := json.Unmarshal(body, &rep); err != nil {
		return RebalanceReport{}, fmt.Errorf("decode rebalance response: %w", err)
	}
	return rep, nil
}

func defaultTriggerDrain(ctx context.Context, gatewayBaseURL string, targetShards int) (DrainReport, error) {
	url := strings.TrimRight(gatewayBaseURL, "/") + "/v1/admin/drain"
	payload, err := json.Marshal(map[string]int{"target_shards": targetShards})
	if err != nil {
		return DrainReport{}, err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, url, bytes.NewReader(payload))
	if err != nil {
		return DrainReport{}, err
	}
	req.Header.Set("Content-Type", "application/json")
	hc := &http.Client{Timeout: 5 * time.Minute}
	resp, err := hc.Do(req)
	if err != nil {
		return DrainReport{}, err
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	if err != nil {
		return DrainReport{}, err
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return DrainReport{}, fmt.Errorf("drain HTTP %d: %s", resp.StatusCode, strings.TrimSpace(string(body)))
	}
	var rep DrainReport
	if err := json.Unmarshal(body, &rep); err != nil {
		return DrainReport{}, fmt.Errorf("decode drain response: %w", err)
	}
	return rep, nil
}

// ShardEndpoints returns the deterministic headless Kubernetes DNS endpoints for every shard pod.
func ShardEndpoints(clusterName, namespace string, shards int32) []string {
	headlessSvc := clusterName + "-shards"
	stsName := clusterName + "-shard"
	out := make([]string, shards)
	for i := int32(0); i < shards; i++ {
		out[i] = fmt.Sprintf("%s-%d.%s.%s.svc.cluster.local:%d", stsName, i, headlessSvc, namespace, shardPort)
	}
	return out
}

func ownerRefs(c api.KibaCluster) []api.OwnerReference {
	if c.Metadata.UID == "" {
		return nil
	}
	return []api.OwnerReference{{
		APIVersion:         api.APIVersion,
		Kind:               api.Kind,
		Name:               c.Metadata.Name,
		UID:                c.Metadata.UID,
		Controller:         true,
		BlockOwnerDeletion: true,
	}}
}

func commonLabels(clusterName, component string) map[string]string {
	return map[string]string{
		"app.kubernetes.io/name":       "kiba",
		"app.kubernetes.io/instance":   clusterName,
		"app.kubernetes.io/component":  component,
		"app.kubernetes.io/managed-by": "kiba-operator",
	}
}

// ReconcileCluster ensures all Kubernetes resources for a KibaCluster exist and match spec,
// then updates KibaCluster.status with live readiness and shard DNS topology.
func ReconcileCluster(ctx context.Context, client *k8s.Client, raw api.KibaCluster) (api.KibaClusterStatus, error) {
	c := raw.WithDefaults()
	ns := c.Metadata.Namespace
	name := c.Metadata.Name
	refs := ownerRefs(c)

	headlessName := name + "-shards"
	stsName := name + "-shard"
	gwName := name + "-gateway"
	draining := raw.Status.RebalancedShards > c.Spec.Shards && c.AutoRebalanceEnabled()
	effectiveShards := c.Spec.Shards
	if draining {
		effectiveShards = raw.Status.RebalancedShards
	}
	endpoints := ShardEndpoints(name, ns, effectiveShards)

	// 1. Reconcile Headless Service for stable shard pod DNS.
	shardLabels := commonLabels(name, "shard")
	headlessSvc := map[string]any{
		"apiVersion": "v1",
		"kind":       "Service",
		"metadata": map[string]any{
			"name":            headlessName,
			"namespace":       ns,
			"labels":          shardLabels,
			"ownerReferences": refs,
		},
		"spec": map[string]any{
			"clusterIP":                "None",
			"publishNotReadyAddresses": true,
			"selector":                 shardLabels,
			"ports": []map[string]any{{
				"name":       "kiba-wire",
				"port":       shardPort,
				"targetPort": shardPort,
			}},
		},
	}
	headlessSvcPatch := map[string]any{
		"metadata": map[string]any{
			"labels":          shardLabels,
			"ownerReferences": refs,
		},
		"spec": map[string]any{
			"publishNotReadyAddresses": true,
			"selector":                 shardLabels,
			"ports": []map[string]any{{
				"name":       "kiba-wire",
				"port":       shardPort,
				"targetPort": shardPort,
			}},
		},
	}
	if err := client.ApplyResourceWithPatch(ctx, fmt.Sprintf("/api/v1/namespaces/%s/services", ns), headlessName, headlessSvc, headlessSvcPatch); err != nil {
		return api.KibaClusterStatus{}, fmt.Errorf("reconcile headless service: %w", err)
	}

	// 2. Reconcile Odin Shard StatefulSet with persistent storage and TCP health probes.
	pvcSpec := map[string]any{
		"accessModes": []string{"ReadWriteOnce"},
		"resources": map[string]any{
			"requests": map[string]any{
				"storage": c.Spec.Engine.StorageSize,
			},
		},
	}
	if c.Spec.Engine.StorageClassName != "" {
		pvcSpec["storageClassName"] = c.Spec.Engine.StorageClassName
	}

	nonRoot := true
	uid := int64(65532)
	engineArgs := []string{
		"--addr", fmt.Sprintf("0.0.0.0:%d", shardPort),
		"--dir", "/var/lib/kiba",
		"--sync", c.Spec.Engine.SyncMode,
		"--flush-interval", c.Spec.Engine.FlushInterval,
		"--compact-threshold", fmt.Sprintf("%d", *c.Spec.Engine.CompactThreshold),
	}
	if c.Spec.Engine.Retention != "" {
		engineArgs = append(engineArgs, "--retention", c.Spec.Engine.Retention)
	}

	stsTemplate := map[string]any{
		"metadata": map[string]any{"labels": shardLabels},
		"spec": map[string]any{
			"terminationGracePeriodSeconds": int64(30),
			"securityContext": map[string]any{
				"runAsNonRoot": nonRoot,
				"runAsUser":    uid,
				"fsGroup":      uid,
			},
			"topologySpreadConstraints": []map[string]any{{
				"maxSkew":           1,
				"topologyKey":       "kubernetes.io/hostname",
				"whenUnsatisfiable": "ScheduleAnyway",
				"labelSelector":     map[string]any{"matchLabels": shardLabels},
			}},
			"containers": []map[string]any{{
				"name":            "kiba-engine",
				"image":           c.Spec.Engine.Image,
				"imagePullPolicy": c.Spec.Engine.ImagePullPolicy,
				"args":            engineArgs,
				"ports": []map[string]any{{
					"name":          "kiba-wire",
					"containerPort": shardPort,
				}},
				"volumeMounts": []map[string]any{{
					"name":      "data",
					"mountPath": "/var/lib/kiba",
				}},
				"readinessProbe": map[string]any{
					"tcpSocket":           map[string]any{"port": shardPort},
					"initialDelaySeconds": 2,
					"periodSeconds":       5,
				},
				"livenessProbe": map[string]any{
					"tcpSocket":           map[string]any{"port": shardPort},
					"initialDelaySeconds": 5,
					"periodSeconds":       15,
				},
				"resources": map[string]any{
					"requests": map[string]any{
						"cpu":    c.Spec.Engine.CPURequest,
						"memory": c.Spec.Engine.MemoryRequest,
					},
					"limits": map[string]any{
						"memory": c.Spec.Engine.MemoryLimit,
					},
				},
			}},
		},
	}

	sts := map[string]any{
		"apiVersion": "apps/v1",
		"kind":       "StatefulSet",
		"metadata": map[string]any{
			"name":            stsName,
			"namespace":       ns,
			"labels":          shardLabels,
			"ownerReferences": refs,
		},
		"spec": map[string]any{
			"serviceName":         headlessName,
			"replicas":            effectiveShards,
			"podManagementPolicy": "Parallel",
			"selector":            map[string]any{"matchLabels": shardLabels},
			"template":            stsTemplate,
			"volumeClaimTemplates": []map[string]any{{
				"metadata": map[string]any{"name": "data"},
				"spec":     pvcSpec,
			}},
		},
	}
	stsPatch := map[string]any{
		"metadata": map[string]any{
			"labels":          shardLabels,
			"ownerReferences": refs,
		},
		"spec": map[string]any{
			"replicas": effectiveShards,
			"template": stsTemplate,
		},
	}
	if err := client.ApplyResourceWithPatch(ctx, fmt.Sprintf("/apis/apps/v1/namespaces/%s/statefulsets", ns), stsName, sts, stsPatch); err != nil {
		return api.KibaClusterStatus{}, fmt.Errorf("reconcile shard statefulset: %w", err)
	}

	// 3. Reconcile Stateless Go Gateway Deployment wired to all shard DNS endpoints.
	gwLabels := commonLabels(name, "gateway")
	gwAnnotations := map[string]string{
		"prometheus.io/scrape": "true",
		"prometheus.io/port":   fmt.Sprintf("%d", c.Spec.Gateway.Port),
		"prometheus.io/path":   "/metrics",
	}
	gwTemplate := map[string]any{
		"metadata": map[string]any{
			"labels":      gwLabels,
			"annotations": gwAnnotations,
		},
		"spec": map[string]any{
			"securityContext": map[string]any{
				"runAsNonRoot": nonRoot,
				"runAsUser":    uid,
			},
			"containers": []map[string]any{{
				"name":            "kiba-gateway",
				"image":           c.Spec.Gateway.Image,
				"imagePullPolicy": c.Spec.Gateway.ImagePullPolicy,
				"args": []string{
					"-addr", fmt.Sprintf(":%d", c.Spec.Gateway.Port),
					"-shards", strings.Join(endpoints, ","),
					"-rf", fmt.Sprintf("%d", c.Spec.ReplicationFactor),
				},
				"ports": []map[string]any{{
					"name":          "http",
					"containerPort": c.Spec.Gateway.Port,
				}},
				"readinessProbe": map[string]any{
					"httpGet":             map[string]any{"path": "/healthz", "port": c.Spec.Gateway.Port},
					"initialDelaySeconds": 2,
					"periodSeconds":       5,
					"timeoutSeconds":      3,
				},
				"livenessProbe": map[string]any{
					"httpGet":             map[string]any{"path": "/livez", "port": c.Spec.Gateway.Port},
					"initialDelaySeconds": 5,
					"periodSeconds":       15,
				},
			}},
		},
	}
	gwDeploy := map[string]any{
		"apiVersion": "apps/v1",
		"kind":       "Deployment",
		"metadata": map[string]any{
			"name":            gwName,
			"namespace":       ns,
			"labels":          gwLabels,
			"ownerReferences": refs,
		},
		"spec": map[string]any{
			"replicas": c.Spec.Gateway.Replicas,
			"selector": map[string]any{"matchLabels": gwLabels},
			"template": gwTemplate,
		},
	}
	gwDeployPatch := map[string]any{
		"metadata": map[string]any{
			"labels":          gwLabels,
			"ownerReferences": refs,
		},
		"spec": map[string]any{
			"replicas": c.Spec.Gateway.Replicas,
			"template": gwTemplate,
		},
	}
	if err := client.ApplyResourceWithPatch(ctx, fmt.Sprintf("/apis/apps/v1/namespaces/%s/deployments", ns), gwName, gwDeploy, gwDeployPatch); err != nil {
		return api.KibaClusterStatus{}, fmt.Errorf("reconcile gateway deployment: %w", err)
	}

	// 4. Reconcile Gateway Service.
	gwSvc := map[string]any{
		"apiVersion": "v1",
		"kind":       "Service",
		"metadata": map[string]any{
			"name":            gwName,
			"namespace":       ns,
			"labels":          gwLabels,
			"ownerReferences": refs,
		},
		"spec": map[string]any{
			"type":     c.Spec.Gateway.ServiceType,
			"selector": gwLabels,
			"ports": []map[string]any{{
				"name":       "http",
				"port":       c.Spec.Gateway.Port,
				"targetPort": c.Spec.Gateway.Port,
			}},
		},
	}
	if err := client.ApplyResource(ctx, fmt.Sprintf("/api/v1/namespaces/%s/services", ns), gwName, gwSvc); err != nil {
		return api.KibaClusterStatus{}, fmt.Errorf("reconcile gateway service: %w", err)
	}

	// 5. Inspect live workload convergence, run autonomous drain/rebalancing on shard or RF transitions, and patch status.
	stsStatus, err := client.GetWorkloadStatus(ctx, fmt.Sprintf("/apis/apps/v1/namespaces/%s/statefulsets/%s", ns, stsName))
	if err != nil {
		return api.KibaClusterStatus{}, fmt.Errorf("read shard statefulset readiness: %w", err)
	}
	gwStatus, err := client.GetWorkloadStatus(ctx, fmt.Sprintf("/apis/apps/v1/namespaces/%s/deployments/%s", ns, gwName))
	if err != nil {
		return api.KibaClusterStatus{}, fmt.Errorf("read gateway deployment readiness: %w", err)
	}

	converged := func(st k8s.WorkloadStatus, desired int32) bool {
		if st.ReadyReplicas < desired {
			return false
		}
		if st.Generation == 0 {
			return true
		}
		return st.ObservedGeneration >= st.Generation &&
			st.UpdatedReplicas == desired &&
			st.Replicas == desired &&
			st.AvailableReplicas >= desired
	}

	readyShards := stsStatus.ReadyReplicas
	readyGateways := gwStatus.ReadyReplicas
	stsConverged := converged(stsStatus, effectiveShards)
	gwConverged := converged(gwStatus, c.Spec.Gateway.Replicas)

	phase := "Pending"
	msg := fmt.Sprintf("waiting for %d/%d shards and %d/%d gateways", readyShards, effectiveShards, readyGateways, c.Spec.Gateway.Replicas)
	if stsConverged && gwConverged {
		phase = "Ready"
		msg = fmt.Sprintf("all %d shards and %d gateways ready", readyShards, readyGateways)
	} else if readyShards > 0 && readyShards < effectiveShards {
		phase = "Degraded"
	}

	rebalancedShards := raw.Status.RebalancedShards
	rebalancedRF := raw.Status.RebalancedReplicationFactor
	desiredRF := c.Spec.ReplicationFactor
	if desiredRF > c.Spec.Shards {
		desiredRF = c.Spec.Shards
	}
	lastRebalanceTime := raw.Status.LastRebalanceTime
	lastRebalanceSummary := raw.Status.LastRebalanceSummary

	if phase == "Ready" {
		gwURL := fmt.Sprintf("http://%s.%s.svc.cluster.local:%d", gwName, ns, c.Spec.Gateway.Port)
		if rebalancedShards == 0 {
			// Initial cluster convergence: mark current shard count and RF as baseline without migrating.
			rebalancedShards = c.Spec.Shards
			rebalancedRF = desiredRF
		} else if draining {
			drep, derr := TriggerDrain(ctx, gwURL, int(c.Spec.Shards))
			if derr != nil {
				phase = "Draining"
				msg = fmt.Sprintf("scale-down drain pending (%d -> %d shards): %v", rebalancedShards, c.Spec.Shards, derr)
			} else {
				rebalancedShards = c.Spec.Shards
				if rebalancedRF > c.Spec.Shards {
					rebalancedRF = c.Spec.Shards
				}
				lastRebalanceTime = time.Now().UTC().Format(time.RFC3339)
				lastRebalanceSummary = fmt.Sprintf("drained %d -> %d shards rows_copied=%d rows_pruned=%d", effectiveShards, c.Spec.Shards, drep.RowsCopied, drep.RowsPruned)
				phase = "Draining"
				msg = lastRebalanceSummary
			}
		} else if rebalancedRF == 0 && rebalancedShards == c.Spec.Shards {
			rebalancedRF = desiredRF
		} else if c.AutoRebalanceEnabled() && (rebalancedShards != c.Spec.Shards || (rebalancedRF != 0 && rebalancedRF != desiredRF)) {
			if c.Spec.Shards == 1 {
				rebalancedShards = 1
				rebalancedRF = desiredRF
			} else {
				rep, rerr := TriggerRebalance(ctx, gwURL)
				if rerr != nil {
					phase = "Rebalancing"
					msg = fmt.Sprintf("autonomous rebalance pending (%d -> %d shards, rf %d -> %d): %v", rebalancedShards, c.Spec.Shards, rebalancedRF, desiredRF, rerr)
				} else if rep.ShardsOnline != int(c.Spec.Shards) {
					phase = "Rebalancing"
					msg = fmt.Sprintf("waiting for gateway rollout to observe %d shards (saw %d)", c.Spec.Shards, rep.ShardsOnline)
				} else {
					rebalancedShards = c.Spec.Shards
					rebalancedRF = desiredRF
					lastRebalanceTime = time.Now().UTC().Format(time.RFC3339)
					lastRebalanceSummary = fmt.Sprintf("vbuckets=%d rows_copied=%d rows_pruned=%d", rep.VBucketsCopied, rep.RowsCopied, rep.RowsPruned)
					msg = fmt.Sprintf("all %d shards and %d gateways ready (rebalanced: %s)", readyShards, readyGateways, lastRebalanceSummary)
				}
			}
		}
	}

	status := api.KibaClusterStatus{
		Phase:                       phase,
		ObservedGeneration:          c.Metadata.Generation,
		DesiredShards:               c.Spec.Shards,
		ReadyShards:                 readyShards,
		DesiredGateways:             c.Spec.Gateway.Replicas,
		ReadyGateways:               readyGateways,
		RebalancedShards:            rebalancedShards,
		RebalancedReplicationFactor: rebalancedRF,
		LastRebalanceTime:           lastRebalanceTime,
		LastRebalanceSummary:        lastRebalanceSummary,
		ShardEndpoints:              endpoints,
		Message:                     msg,
	}

	if err := client.PatchKibaClusterStatus(ctx, ns, name, status); err != nil {
		return status, fmt.Errorf("patch kibacluster status: %w", err)
	}
	return status, nil
}
