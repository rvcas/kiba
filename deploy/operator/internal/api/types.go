package api

const (
	Group      = "kiba.dev"
	Version    = "v1alpha1"
	APIVersion = Group + "/" + Version
	Kind       = "KibaCluster"
	Plural     = "kibaclusters"
)

type OwnerReference struct {
	APIVersion         string `json:"apiVersion"`
	Kind               string `json:"kind"`
	Name               string `json:"name"`
	UID                string `json:"uid"`
	Controller         bool   `json:"controller"`
	BlockOwnerDeletion bool   `json:"blockOwnerDeletion"`
}

type ObjectMeta struct {
	Name            string            `json:"name"`
	Namespace       string            `json:"namespace,omitempty"`
	UID             string            `json:"uid,omitempty"`
	Generation      int64             `json:"generation,omitempty"`
	ResourceVersion string            `json:"resourceVersion,omitempty"`
	Labels          map[string]string `json:"labels,omitempty"`
	OwnerReferences []OwnerReference  `json:"ownerReferences,omitempty"`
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

type GatewaySpec struct {
	Image           string `json:"image,omitempty"`
	ImagePullPolicy string `json:"imagePullPolicy,omitempty"`
	Replicas        int32  `json:"replicas,omitempty"`
	ServiceType     string `json:"serviceType,omitempty"`
	Port            int32  `json:"port,omitempty"`
}

type KibaClusterSpec struct {
	Shards            int32       `json:"shards"`
	ReplicationFactor int32       `json:"replicationFactor,omitempty"`
	AutoRebalance     *bool       `json:"autoRebalance,omitempty"`
	Engine            EngineSpec  `json:"engine,omitempty"`
	Gateway           GatewaySpec `json:"gateway,omitempty"`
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

type KibaCluster struct {
	APIVersion string            `json:"apiVersion"`
	Kind       string            `json:"kind"`
	Metadata   ObjectMeta        `json:"metadata"`
	Spec       KibaClusterSpec   `json:"spec"`
	Status     KibaClusterStatus `json:"status,omitempty"`
}

// AutoRebalanceEnabled returns true unless spec.autoRebalance is explicitly set to false.
func (c *KibaCluster) AutoRebalanceEnabled() bool {
	if c.Spec.AutoRebalance == nil {
		return true
	}
	return *c.Spec.AutoRebalance
}

type KibaClusterList struct {
	APIVersion string        `json:"apiVersion"`
	Kind       string        `json:"kind"`
	Items      []KibaCluster `json:"items"`
}

func (c *KibaCluster) WithDefaults() KibaCluster {
	out := *c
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
	if out.Metadata.Namespace == "" {
		out.Metadata.Namespace = "default"
	}
	return out
}
