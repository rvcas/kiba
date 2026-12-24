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

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/util/intstr"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	"sigs.k8s.io/controller-runtime/pkg/log"

	"github.com/rvcas/kiba/deploy/operator/internal/api"
)

const shardPort int32 = 9100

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

func commonLabels(clusterName, component string) map[string]string {
	return map[string]string{
		"app.kubernetes.io/name":       "kiba",
		"app.kubernetes.io/instance":   clusterName,
		"app.kubernetes.io/component":  component,
		"app.kubernetes.io/managed-by": "kiba-operator",
	}
}

func boolPtr(v bool) *bool    { return &v }
func int64Ptr(v int64) *int64 { return &v }
func int32Ptr(v int32) *int32 { return &v }

// KibaClusterReconciler reconciles KibaCluster custom resources using controller-runtime.
type KibaClusterReconciler struct {
	client.Client
	Scheme         *runtime.Scheme
	ResyncInterval time.Duration
}

// SetupWithManager registers event-driven watches for KibaCluster and owned workloads.
func (r *KibaClusterReconciler) SetupWithManager(mgr ctrl.Manager) error {
	return ctrl.NewControllerManagedBy(mgr).
		For(&api.KibaCluster{}).
		Owns(&appsv1.StatefulSet{}).
		Owns(&appsv1.Deployment{}).
		Owns(&corev1.Service{}).
		Complete(r)
}

// Reconcile ensures headless Service, shard StatefulSet, gateway Deployment & Service match
// the KibaCluster spec, performs autonomous scale-out rebalance / scale-down drain / RF rebalance,
// and updates KibaCluster.status.
func (r *KibaClusterReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	logger := log.FromContext(ctx)

	var raw api.KibaCluster
	if err := r.Get(ctx, req.NamespacedName, &raw); err != nil {
		if apierrors.IsNotFound(err) {
			return ctrl.Result{}, nil
		}
		return ctrl.Result{}, err
	}

	c := raw.WithDefaults()
	ns := c.Namespace
	name := c.Name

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
	headlessSvc := &corev1.Service{ObjectMeta: metav1.ObjectMeta{Name: headlessName, Namespace: ns}}
	if _, err := controllerutil.CreateOrUpdate(ctx, r.Client, headlessSvc, func() error {
		headlessSvc.Labels = shardLabels
		if err := controllerutil.SetControllerReference(&raw, headlessSvc, r.Scheme); err != nil {
			return err
		}
		if headlessSvc.CreationTimestamp.IsZero() && headlessSvc.Spec.ClusterIP == "" {
			headlessSvc.Spec.ClusterIP = corev1.ClusterIPNone
		}
		headlessSvc.Spec.PublishNotReadyAddresses = true
		headlessSvc.Spec.Selector = shardLabels
		headlessSvc.Spec.Ports = []corev1.ServicePort{{
			Name:       "kiba-wire",
			Port:       shardPort,
			TargetPort: intstr.FromInt32(shardPort),
		}}
		return nil
	}); err != nil {
		return ctrl.Result{}, fmt.Errorf("reconcile headless service: %w", err)
	}

	// 2. Reconcile Odin Shard StatefulSet (never mutate immutable StatefulSet fields on existing objects).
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

	storageQty := resource.MustParse(c.Spec.Engine.StorageSize)
	cpuReq := resource.MustParse(c.Spec.Engine.CPURequest)
	memReq := resource.MustParse(c.Spec.Engine.MemoryRequest)
	memLim := resource.MustParse(c.Spec.Engine.MemoryLimit)

	stsTemplate := corev1.PodTemplateSpec{
		ObjectMeta: metav1.ObjectMeta{Labels: shardLabels},
		Spec: corev1.PodSpec{
			TerminationGracePeriodSeconds: int64Ptr(30),
			SecurityContext: &corev1.PodSecurityContext{
				RunAsNonRoot: boolPtr(true),
				RunAsUser:    int64Ptr(65532),
				FSGroup:      int64Ptr(65532),
			},
			TopologySpreadConstraints: []corev1.TopologySpreadConstraint{{
				MaxSkew:           1,
				TopologyKey:       "kubernetes.io/hostname",
				WhenUnsatisfiable: corev1.ScheduleAnyway,
				LabelSelector:     &metav1.LabelSelector{MatchLabels: shardLabels},
			}},
			Containers: []corev1.Container{{
				Name:            "kiba-engine",
				Image:           c.Spec.Engine.Image,
				ImagePullPolicy: corev1.PullPolicy(c.Spec.Engine.ImagePullPolicy),
				Args:            engineArgs,
				Ports: []corev1.ContainerPort{{
					Name:          "kiba-wire",
					ContainerPort: shardPort,
				}},
				VolumeMounts: []corev1.VolumeMount{{
					Name:      "data",
					MountPath: "/var/lib/kiba",
				}},
				ReadinessProbe: &corev1.Probe{
					ProbeHandler: corev1.ProbeHandler{
						TCPSocket: &corev1.TCPSocketAction{Port: intstr.FromInt32(shardPort)},
					},
					InitialDelaySeconds: 2,
					PeriodSeconds:       5,
				},
				LivenessProbe: &corev1.Probe{
					ProbeHandler: corev1.ProbeHandler{
						TCPSocket: &corev1.TCPSocketAction{Port: intstr.FromInt32(shardPort)},
					},
					InitialDelaySeconds: 5,
					PeriodSeconds:       15,
				},
				Resources: corev1.ResourceRequirements{
					Requests: corev1.ResourceList{
						corev1.ResourceCPU:    cpuReq,
						corev1.ResourceMemory: memReq,
					},
					Limits: corev1.ResourceList{
						corev1.ResourceMemory: memLim,
					},
				},
			}},
		},
	}

	sts := &appsv1.StatefulSet{ObjectMeta: metav1.ObjectMeta{Name: stsName, Namespace: ns}}
	if _, err := controllerutil.CreateOrUpdate(ctx, r.Client, sts, func() error {
		sts.Labels = shardLabels
		if err := controllerutil.SetControllerReference(&raw, sts, r.Scheme); err != nil {
			return err
		}
		// Only set immutable StatefulSet fields on initial creation.
		if sts.CreationTimestamp.IsZero() && sts.Spec.Selector == nil {
			sts.Spec.ServiceName = headlessName
			sts.Spec.PodManagementPolicy = appsv1.ParallelPodManagement
			sts.Spec.Selector = &metav1.LabelSelector{MatchLabels: shardLabels}
			pvc := corev1.PersistentVolumeClaim{
				ObjectMeta: metav1.ObjectMeta{Name: "data"},
				Spec: corev1.PersistentVolumeClaimSpec{
					AccessModes: []corev1.PersistentVolumeAccessMode{corev1.ReadWriteOnce},
					Resources: corev1.VolumeResourceRequirements{
						Requests: corev1.ResourceList{
							corev1.ResourceStorage: storageQty,
						},
					},
				},
			}
			if c.Spec.Engine.StorageClassName != "" {
				sc := c.Spec.Engine.StorageClassName
				pvc.Spec.StorageClassName = &sc
			}
			sts.Spec.VolumeClaimTemplates = []corev1.PersistentVolumeClaim{pvc}
		}
		sts.Spec.Replicas = int32Ptr(effectiveShards)
		sts.Spec.Template = stsTemplate
		return nil
	}); err != nil {
		return ctrl.Result{}, fmt.Errorf("reconcile shard statefulset: %w", err)
	}

	// 3. Reconcile Stateless Go Gateway Deployment exposing HTTP and OTLP/gRPC.
	gwLabels := commonLabels(name, "gateway")
	gwAnnotations := map[string]string{
		"prometheus.io/scrape": "true",
		"prometheus.io/port":   fmt.Sprintf("%d", c.Spec.Gateway.Port),
		"prometheus.io/path":   "/metrics",
	}
	gwTemplate := corev1.PodTemplateSpec{
		ObjectMeta: metav1.ObjectMeta{
			Labels:      gwLabels,
			Annotations: gwAnnotations,
		},
		Spec: corev1.PodSpec{
			SecurityContext: &corev1.PodSecurityContext{
				RunAsNonRoot: boolPtr(true),
				RunAsUser:    int64Ptr(65532),
			},
			Containers: []corev1.Container{{
				Name:            "kiba-gateway",
				Image:           c.Spec.Gateway.Image,
				ImagePullPolicy: corev1.PullPolicy(c.Spec.Gateway.ImagePullPolicy),
				Args: []string{
					"-addr", fmt.Sprintf(":%d", c.Spec.Gateway.Port),
					"-grpc-addr", fmt.Sprintf(":%d", c.Spec.Gateway.GRPCPort),
					"-shards", strings.Join(endpoints, ","),
					"-rf", fmt.Sprintf("%d", c.Spec.ReplicationFactor),
				},
				Ports: []corev1.ContainerPort{
					{Name: "http", ContainerPort: c.Spec.Gateway.Port},
					{Name: "otlp-grpc", ContainerPort: c.Spec.Gateway.GRPCPort},
				},
				ReadinessProbe: &corev1.Probe{
					ProbeHandler: corev1.ProbeHandler{
						HTTPGet: &corev1.HTTPGetAction{Path: "/healthz", Port: intstr.FromInt32(c.Spec.Gateway.Port)},
					},
					InitialDelaySeconds: 2,
					PeriodSeconds:       5,
					TimeoutSeconds:      3,
				},
				LivenessProbe: &corev1.Probe{
					ProbeHandler: corev1.ProbeHandler{
						HTTPGet: &corev1.HTTPGetAction{Path: "/livez", Port: intstr.FromInt32(c.Spec.Gateway.Port)},
					},
					InitialDelaySeconds: 5,
					PeriodSeconds:       15,
				},
			}},
		},
	}

	gwDeploy := &appsv1.Deployment{ObjectMeta: metav1.ObjectMeta{Name: gwName, Namespace: ns}}
	if _, err := controllerutil.CreateOrUpdate(ctx, r.Client, gwDeploy, func() error {
		gwDeploy.Labels = gwLabels
		if err := controllerutil.SetControllerReference(&raw, gwDeploy, r.Scheme); err != nil {
			return err
		}
		if gwDeploy.CreationTimestamp.IsZero() && gwDeploy.Spec.Selector == nil {
			gwDeploy.Spec.Selector = &metav1.LabelSelector{MatchLabels: gwLabels}
		}
		gwDeploy.Spec.Replicas = int32Ptr(c.Spec.Gateway.Replicas)
		gwDeploy.Spec.Template = gwTemplate
		return nil
	}); err != nil {
		return ctrl.Result{}, fmt.Errorf("reconcile gateway deployment: %w", err)
	}

	// 4. Reconcile Gateway Service exposing HTTP and OTLP/gRPC.
	gwSvc := &corev1.Service{ObjectMeta: metav1.ObjectMeta{Name: gwName, Namespace: ns}}
	if _, err := controllerutil.CreateOrUpdate(ctx, r.Client, gwSvc, func() error {
		gwSvc.Labels = gwLabels
		if err := controllerutil.SetControllerReference(&raw, gwSvc, r.Scheme); err != nil {
			return err
		}
		gwSvc.Spec.Type = corev1.ServiceType(c.Spec.Gateway.ServiceType)
		gwSvc.Spec.Selector = gwLabels
		gwSvc.Spec.Ports = []corev1.ServicePort{
			{
				Name:       "http",
				Port:       c.Spec.Gateway.Port,
				TargetPort: intstr.FromInt32(c.Spec.Gateway.Port),
			},
			{
				Name:       "otlp-grpc",
				Port:       c.Spec.Gateway.GRPCPort,
				TargetPort: intstr.FromInt32(c.Spec.Gateway.GRPCPort),
			},
		}
		return nil
	}); err != nil {
		return ctrl.Result{}, fmt.Errorf("reconcile gateway service: %w", err)
	}

	// 5. Inspect live workload convergence, run autonomous drain/rebalancing on shard or RF transitions, and patch status.
	var liveSts appsv1.StatefulSet
	if err := r.Get(ctx, client.ObjectKey{Namespace: ns, Name: stsName}, &liveSts); err != nil {
		return ctrl.Result{}, fmt.Errorf("read shard statefulset readiness: %w", err)
	}
	var liveGw appsv1.Deployment
	if err := r.Get(ctx, client.ObjectKey{Namespace: ns, Name: gwName}, &liveGw); err != nil {
		return ctrl.Result{}, fmt.Errorf("read gateway deployment readiness: %w", err)
	}

	stsConverged := workloadConverged(
		liveSts.Generation, liveSts.Status.ObservedGeneration,
		liveSts.Status.Replicas, liveSts.Status.UpdatedReplicas,
		liveSts.Status.ReadyReplicas, liveSts.Status.AvailableReplicas,
		effectiveShards,
	)
	gwConverged := workloadConverged(
		liveGw.Generation, liveGw.Status.ObservedGeneration,
		liveGw.Status.Replicas, liveGw.Status.UpdatedReplicas,
		liveGw.Status.ReadyReplicas, liveGw.Status.AvailableReplicas,
		c.Spec.Gateway.Replicas,
	)

	readyShards := liveSts.Status.ReadyReplicas
	readyGateways := liveGw.Status.ReadyReplicas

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
	drainCompleted := false

	if phase == "Ready" {
		gwURL := fmt.Sprintf("http://%s.%s.svc.cluster.local:%d", gwName, ns, c.Spec.Gateway.Port)
		if rebalancedShards == 0 {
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
				drainCompleted = true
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

	before := raw.DeepCopy()
	raw.Status = api.KibaClusterStatus{
		Phase:                       phase,
		ObservedGeneration:          c.Generation,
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
	if err := r.Status().Patch(ctx, &raw, client.MergeFrom(before)); err != nil {
		return ctrl.Result{}, fmt.Errorf("patch kibacluster status: %w", err)
	}

	logger.Info("reconciled KibaCluster",
		"phase", phase,
		"shards", fmt.Sprintf("%d/%d", readyShards, c.Spec.Shards),
		"gateways", fmt.Sprintf("%d/%d", readyGateways, c.Spec.Gateway.Replicas),
		"rebalancedShards", rebalancedShards,
		"message", msg,
	)

	if drainCompleted {
		return ctrl.Result{RequeueAfter: 2 * time.Second}, nil
	}
	if phase != "Ready" {
		return ctrl.Result{RequeueAfter: 3 * time.Second}, nil
	}
	requeue := r.ResyncInterval
	if requeue <= 0 {
		requeue = 30 * time.Second
	}
	return ctrl.Result{RequeueAfter: requeue}, nil
}

func workloadConverged(gen, observedGen int64, replicas, updated, ready, available, desired int32) bool {
	if ready < desired {
		return false
	}
	if gen == 0 {
		return true
	}
	return observedGen >= gen &&
		updated == desired &&
		replicas == desired &&
		available >= desired
}
