package api

import (
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
)

const (
	Group      = "kiba.dev"
	Version    = "v1alpha1"
	APIVersion = Group + "/" + Version
	Kind       = "KibaCluster"
	Plural     = "kibaclusters"
)

// SchemeGroupVersion identifies the kiba.dev/v1alpha1 API group version.
var SchemeGroupVersion = schema.GroupVersion{Group: Group, Version: Version}

// AddToScheme registers KibaCluster and KibaClusterList with a runtime.Scheme.
func AddToScheme(s *runtime.Scheme) error {
	s.AddKnownTypes(SchemeGroupVersion, &KibaCluster{}, &KibaClusterList{})
	metav1.AddToGroupVersion(s, SchemeGroupVersion)
	return nil
}

type EngineSpec struct {
	Image            string `json:"image,omitempty"`
	ImagePullPolicy  string `json:"imagePullPolicy,omitempty"`
	SyncMode         string `json:"syncMode,omitempty"`
	FlushInterval    string `json:"flushInterval,omitempty"`
	CompactThreshold *int32 `json:"compactThreshold,omitempty"`
	Retention        string `json:"retention,omitempty"`
	StorageSize      string `json:"storageSize,omitempty"`
	StorageClassName string `json:"storageClassName,omitempty"`
	CPURequest       string `json:"cpuRequest,omitempty"`
	MemoryRequest    string `json:"memoryRequest,omitempty"`
	MemoryLimit      string `json:"memoryLimit,omitempty"`
}

func (in *EngineSpec) DeepCopyInto(out *EngineSpec) {
	*out = *in
	if in.CompactThreshold != nil {
		v := *in.CompactThreshold
		out.CompactThreshold = &v
	}
}

type GatewaySpec struct {
	Image           string `json:"image,omitempty"`
	ImagePullPolicy string `json:"imagePullPolicy,omitempty"`
	Replicas        int32  `json:"replicas,omitempty"`
	ServiceType     string `json:"serviceType,omitempty"`
	Port            int32  `json:"port,omitempty"`
	GRPCPort        int32  `json:"grpcPort,omitempty"`
}

type KibaClusterSpec struct {
	Shards            int32       `json:"shards"`
	ReplicationFactor int32       `json:"replicationFactor,omitempty"`
	AutoRebalance     *bool       `json:"autoRebalance,omitempty"`
	Engine            EngineSpec  `json:"engine,omitempty"`
	Gateway           GatewaySpec `json:"gateway,omitempty"`
}

func (in *KibaClusterSpec) DeepCopyInto(out *KibaClusterSpec) {
	*out = *in
	if in.AutoRebalance != nil {
		v := *in.AutoRebalance
		out.AutoRebalance = &v
	}
	in.Engine.DeepCopyInto(&out.Engine)
	out.Gateway = in.Gateway
}

type KibaClusterStatus struct {
	Phase                       string   `json:"phase,omitempty"`
	ObservedGeneration          int64    `json:"observedGeneration,omitempty"`
	DesiredShards               int32    `json:"desiredShards,omitempty"`
	ReadyShards                 int32    `json:"readyShards,omitempty"`
	DesiredGateways             int32    `json:"desiredGateways,omitempty"`
	ReadyGateways               int32    `json:"readyGateways,omitempty"`
	RebalancedShards            int32    `json:"rebalancedShards,omitempty"`
	RebalancedReplicationFactor int32    `json:"rebalancedReplicationFactor,omitempty"`
	LastRebalanceTime           string   `json:"lastRebalanceTime,omitempty"`
	LastRebalanceSummary        string   `json:"lastRebalanceSummary,omitempty"`
	ShardEndpoints              []string `json:"shardEndpoints,omitempty"`
	Message                     string   `json:"message,omitempty"`
}

func (in *KibaClusterStatus) DeepCopyInto(out *KibaClusterStatus) {
	*out = *in
	if in.ShardEndpoints != nil {
		out.ShardEndpoints = make([]string, len(in.ShardEndpoints))
		copy(out.ShardEndpoints, in.ShardEndpoints)
	}
}

type KibaCluster struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`

	Spec   KibaClusterSpec   `json:"spec"`
	Status KibaClusterStatus `json:"status,omitempty"`
}

func (in *KibaCluster) DeepCopyInto(out *KibaCluster) {
	*out = *in
	out.TypeMeta = in.TypeMeta
	in.ObjectMeta.DeepCopyInto(&out.ObjectMeta)
	in.Spec.DeepCopyInto(&out.Spec)
	in.Status.DeepCopyInto(&out.Status)
}

func (in *KibaCluster) DeepCopy() *KibaCluster {
	if in == nil {
		return nil
	}
	out := new(KibaCluster)
	in.DeepCopyInto(out)
	return out
}

func (in *KibaCluster) DeepCopyObject() runtime.Object {
	if c := in.DeepCopy(); c != nil {
		return c
	}
	return nil
}

// AutoRebalanceEnabled returns true unless spec.autoRebalance is explicitly set to false.
func (c *KibaCluster) AutoRebalanceEnabled() bool {
	if c.Spec.AutoRebalance == nil {
		return true
	}
	return *c.Spec.AutoRebalance
}

type KibaClusterList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`
	Items           []KibaCluster `json:"items"`
}

func (in *KibaClusterList) DeepCopyInto(out *KibaClusterList) {
	*out = *in
	out.TypeMeta = in.TypeMeta
	in.ListMeta.DeepCopyInto(&out.ListMeta)
	if in.Items != nil {
		out.Items = make([]KibaCluster, len(in.Items))
		for i := range in.Items {
			in.Items[i].DeepCopyInto(&out.Items[i])
		}
	}
}

func (in *KibaClusterList) DeepCopy() *KibaClusterList {
	if in == nil {
		return nil
	}
	out := new(KibaClusterList)
	in.DeepCopyInto(out)
	return out
}

func (in *KibaClusterList) DeepCopyObject() runtime.Object {
	if c := in.DeepCopy(); c != nil {
		return c
	}
	return nil
}

func (c *KibaCluster) WithDefaults() KibaCluster {
	out := *c.DeepCopy()
	if out.Spec.Shards < 1 {
		out.Spec.Shards = 1
	}
	if out.Spec.Shards > 64 {
		out.Spec.Shards = 64
	}
	if out.Spec.ReplicationFactor < 1 {
		out.Spec.ReplicationFactor = 1
	}
	if out.Spec.Engine.Image == "" {
		out.Spec.Engine.Image = "ghcr.io/rvcas/kiba-engine:0.1.0"
	}
	if out.Spec.Engine.ImagePullPolicy == "" {
		out.Spec.Engine.ImagePullPolicy = "IfNotPresent"
	}
	if out.Spec.Engine.SyncMode == "" {
		out.Spec.Engine.SyncMode = "flush"
	}
	if out.Spec.Engine.FlushInterval == "" {
		out.Spec.Engine.FlushInterval = "30s"
	}
	if out.Spec.Engine.CompactThreshold == nil {
		def := int32(4)
		out.Spec.Engine.CompactThreshold = &def
	}
	if out.Spec.Engine.StorageSize == "" {
		out.Spec.Engine.StorageSize = "100Gi"
	}
	if out.Spec.Engine.CPURequest == "" {
		out.Spec.Engine.CPURequest = "1"
	}
	if out.Spec.Engine.MemoryRequest == "" {
		out.Spec.Engine.MemoryRequest = "2Gi"
	}
	if out.Spec.Engine.MemoryLimit == "" {
		out.Spec.Engine.MemoryLimit = "4Gi"
	}
	if out.Spec.Gateway.Image == "" {
		out.Spec.Gateway.Image = "ghcr.io/rvcas/kiba-gateway:0.1.0"
	}
	if out.Spec.Gateway.ImagePullPolicy == "" {
		out.Spec.Gateway.ImagePullPolicy = "IfNotPresent"
	}
	if out.Spec.Gateway.Replicas < 1 {
		out.Spec.Gateway.Replicas = 2
	}
	if out.Spec.Gateway.ServiceType == "" {
		out.Spec.Gateway.ServiceType = "ClusterIP"
	}
	if out.Spec.Gateway.Port <= 0 {
		out.Spec.Gateway.Port = 8080
	}
	if out.Spec.Gateway.GRPCPort <= 0 {
		out.Spec.Gateway.GRPCPort = 4317
	}
	if out.Namespace == "" {
		out.Namespace = "default"
	}
	return out
}
