// Package k8s implements a minimal, zero-dependency Kubernetes API REST client
// using Go's standard net/http and crypto/tls packages.
package k8s

import (
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/rvcas/kiba/deploy/operator/internal/api"
)

const (
	serviceAccountTokenPath = "/var/run/secrets/kubernetes.io/serviceaccount/token"
	serviceAccountCAPath    = "/var/run/secrets/kubernetes.io/serviceaccount/ca.crt"
	defaultTokenTTL         = 60 * time.Second
)

type Client struct {
	baseURL       string
	httpClient    *http.Client
	tokenPath     string
	tokenTTL      time.Duration
	tokenMu       sync.RWMutex
	token         string
	tokenLoadedAt time.Time
	authHealthy   atomic.Bool
}

// NewClient constructs a Kubernetes REST client targeting an explicit apiserver URL (e.g. kubectl proxy or mock server).
func NewClient(baseURL, bearerToken string, httpClient *http.Client) *Client {
	if httpClient == nil {
		httpClient = &http.Client{Timeout: 15 * time.Second}
	}
	c := &Client{
		baseURL:    strings.TrimRight(baseURL, "/"),
		token:      bearerToken,
		httpClient: httpClient,
	}
	c.authHealthy.Store(true)
	return c
}

// NewInClusterClient configures TLS and rotating bearer-token auth from the Pod's mounted ServiceAccount.
func NewInClusterClient() (*Client, error) {
	host := os.Getenv("KUBERNETES_SERVICE_HOST")
	port := os.Getenv("KUBERNETES_SERVICE_PORT")
	if host == "" || port == "" {
		return nil, errors.New("not running in-cluster (KUBERNETES_SERVICE_HOST/PORT unset); pass -apiserver")
	}

	tokenBytes, err := os.ReadFile(serviceAccountTokenPath)
	if err != nil {
		return nil, fmt.Errorf("read serviceaccount token: %w", err)
	}
	caBytes, err := os.ReadFile(serviceAccountCAPath)
	if err != nil {
		return nil, fmt.Errorf("read serviceaccount ca.crt: %w", err)
	}

	pool := x509.NewCertPool()
	if !pool.AppendCertsFromPEM(caBytes) {
		return nil, errors.New("failed to parse serviceaccount CA certificate")
	}

	hc := &http.Client{
		Timeout: 15 * time.Second,
		Transport: &http.Transport{
			TLSClientConfig: &tls.Config{
				RootCAs:    pool,
				MinVersion: tls.VersionTLS12,
			},
		},
	}

	c := &Client{
		baseURL:       "https://" + net.JoinHostPort(host, port),
		tokenPath:     serviceAccountTokenPath,
		tokenTTL:      defaultTokenTTL,
		token:         strings.TrimSpace(string(tokenBytes)),
		tokenLoadedAt: time.Now(),
		httpClient:    hc,
	}
	c.authHealthy.Store(true)
	return c, nil
}

// AuthHealthy reports whether the client's bearer token authentication is currently healthy.
func (c *Client) AuthHealthy() bool {
	return c.authHealthy.Load()
}

func (c *Client) currentToken(forceReload bool) (string, error) {
	if c.tokenPath == "" {
		return c.token, nil
	}
	ttl := c.tokenTTL
	if ttl <= 0 {
		ttl = defaultTokenTTL
	}
	if !forceReload {
		c.tokenMu.RLock()
		if c.token != "" && time.Since(c.tokenLoadedAt) < ttl {
			tok := c.token
			c.tokenMu.RUnlock()
			return tok, nil
		}
		c.tokenMu.RUnlock()
	}

	c.tokenMu.Lock()
	defer c.tokenMu.Unlock()
	if !forceReload && c.token != "" && time.Since(c.tokenLoadedAt) < ttl {
		return c.token, nil
	}
	raw, err := os.ReadFile(c.tokenPath)
	if err != nil {
		c.authHealthy.Store(false)
		return "", fmt.Errorf("reload serviceaccount token: %w", err)
	}
	tok := strings.TrimSpace(string(raw))
	c.token = tok
	c.tokenLoadedAt = time.Now()
	c.authHealthy.Store(true)
	return tok, nil
}

func (c *Client) doOnce(ctx context.Context, method, path, contentType string, bodyBytes []byte, tok string) (int, []byte, error) {
	var bodyReader io.Reader
	if bodyBytes != nil {
		bodyReader = bytes.NewReader(bodyBytes)
	}
	req, err := http.NewRequestWithContext(ctx, method, c.baseURL+path, bodyReader)
	if err != nil {
		return 0, nil, err
	}
	req.Header.Set("Accept", "application/json")
	if contentType != "" {
		req.Header.Set("Content-Type", contentType)
	}
	if tok != "" {
		req.Header.Set("Authorization", "Bearer "+tok)
	}

	resp, err := c.httpClient.Do(req)
	if err != nil {
		return 0, nil, err
	}
	defer resp.Body.Close()

	respBody, err := io.ReadAll(io.LimitReader(resp.Body, 16<<20))
	if err != nil {
		return resp.StatusCode, nil, err
	}
	return resp.StatusCode, respBody, nil
}

func (c *Client) do(ctx context.Context, method, path, contentType string, body any) (int, []byte, error) {
	var bodyBytes []byte
	if body != nil {
		b, err := json.Marshal(body)
		if err != nil {
			return 0, nil, err
		}
		bodyBytes = b
	}

	tok, err := c.currentToken(false)
	if err != nil {
		return 0, nil, err
	}
	code, respBody, err := c.doOnce(ctx, method, path, contentType, bodyBytes, tok)
	if err != nil {
		return code, respBody, err
	}
	if code == http.StatusUnauthorized && c.tokenPath != "" {
		newTok, rerr := c.currentToken(true)
		if rerr == nil {
			code, respBody, err = c.doOnce(ctx, method, path, contentType, bodyBytes, newTok)
			if err != nil {
				return code, respBody, err
			}
		}
	}
	if code == http.StatusUnauthorized {
		c.authHealthy.Store(false)
	} else {
		c.authHealthy.Store(true)
	}
	return code, respBody, nil
}

// ListKibaClusters lists all KibaCluster CRs in namespace (or across all namespaces if empty).
func (c *Client) ListKibaClusters(ctx context.Context, namespace string) ([]api.KibaCluster, error) {
	path := fmt.Sprintf("/apis/%s/%s/%s", api.Group, api.Version, api.Plural)
	if namespace != "" {
		path = fmt.Sprintf("/apis/%s/%s/namespaces/%s/%s", api.Group, api.Version, namespace, api.Plural)
	}
	code, body, err := c.do(ctx, http.MethodGet, path, "", nil)
	if err != nil {
		return nil, err
	}
	if code < 200 || code >= 300 {
		return nil, fmt.Errorf("list kibaclusters HTTP %d: %s", code, string(body))
	}
	var list api.KibaClusterList
	if err := json.Unmarshal(body, &list); err != nil {
		return nil, err
	}
	return list.Items, nil
}

// ApplyResource idempotently creates (POST) or merge-patches (PATCH) a Kubernetes resource.
func (c *Client) ApplyResource(ctx context.Context, collectionPath, name string, obj any) error {
	return c.ApplyResourceWithPatch(ctx, collectionPath, name, obj, obj)
}

// ApplyResourceWithPatch creates a resource using createObj if absent, or merge-patches it
// using patchObj if it already exists (avoiding immutable fields like StatefulSet.spec.volumeClaimTemplates).
func (c *Client) ApplyResourceWithPatch(ctx context.Context, collectionPath, name string, createObj, patchObj any) error {
	itemPath := collectionPath + "/" + name
	code, body, err := c.do(ctx, http.MethodGet, itemPath, "", nil)
	if err != nil {
		return err
	}
	if code == http.StatusNotFound {
		pcode, pbody, perr := c.do(ctx, http.MethodPost, collectionPath, "application/json", createObj)
		if perr != nil {
			return perr
		}
		if pcode < 200 || pcode >= 300 {
			return fmt.Errorf("create %s HTTP %d: %s", itemPath, pcode, string(pbody))
		}
		return nil
	}
	if code < 200 || code >= 300 {
		return fmt.Errorf("get %s HTTP %d: %s", itemPath, code, string(body))
	}

	pcode, pbody, perr := c.do(ctx, http.MethodPatch, itemPath, "application/merge-patch+json", patchObj)
	if perr != nil {
		return perr
	}
	if pcode < 200 || pcode >= 300 {
		return fmt.Errorf("patch %s HTTP %d: %s", itemPath, pcode, string(pbody))
	}
	return nil
}

// WorkloadStatus captures rollout convergence fields from a StatefulSet or Deployment.
type WorkloadStatus struct {
	Generation         int64
	ObservedGeneration int64
	Replicas           int32
	ReadyReplicas      int32
	AvailableReplicas  int32
	UpdatedReplicas    int32
	CurrentReplicas    int32
}

// GetWorkloadStatus reads generation and replica status from a StatefulSet or Deployment.
func (c *Client) GetWorkloadStatus(ctx context.Context, itemPath string) (WorkloadStatus, error) {
	code, body, err := c.do(ctx, http.MethodGet, itemPath, "", nil)
	if err != nil {
		return WorkloadStatus{}, err
	}
	if code == http.StatusNotFound {
		return WorkloadStatus{}, nil
	}
	if code < 200 || code >= 300 {
		return WorkloadStatus{}, fmt.Errorf("get %s HTTP %d: %s", itemPath, code, string(body))
	}
	var payload struct {
		Metadata struct {
			Generation int64 `json:"generation"`
		} `json:"metadata"`
		Status struct {
			ObservedGeneration int64 `json:"observedGeneration"`
			Replicas           int32 `json:"replicas"`
			ReadyReplicas      int32 `json:"readyReplicas"`
			AvailableReplicas  int32 `json:"availableReplicas"`
			UpdatedReplicas    int32 `json:"updatedReplicas"`
			CurrentReplicas    int32 `json:"currentReplicas"`
		} `json:"status"`
	}
	if err := json.Unmarshal(body, &payload); err != nil {
		return WorkloadStatus{}, err
	}
	return WorkloadStatus{
		Generation:         payload.Metadata.Generation,
		ObservedGeneration: payload.Status.ObservedGeneration,
		Replicas:           payload.Status.Replicas,
		ReadyReplicas:      payload.Status.ReadyReplicas,
		AvailableReplicas:  payload.Status.AvailableReplicas,
		UpdatedReplicas:    payload.Status.UpdatedReplicas,
		CurrentReplicas:    payload.Status.CurrentReplicas,
	}, nil
}

// GetReadyReplicas reads .status.readyReplicas from a StatefulSet or Deployment.
func (c *Client) GetReadyReplicas(ctx context.Context, itemPath string) (int32, error) {
	st, err := c.GetWorkloadStatus(ctx, itemPath)
	return st.ReadyReplicas, err
}

// PatchKibaClusterStatus updates the /status subresource of a KibaCluster.
func (c *Client) PatchKibaClusterStatus(ctx context.Context, namespace, name string, st api.KibaClusterStatus) error {
	path := fmt.Sprintf("/apis/%s/%s/namespaces/%s/%s/%s/status", api.Group, api.Version, namespace, api.Plural, name)
	payload := map[string]any{"status": st}
	code, body, err := c.do(ctx, http.MethodPatch, path, "application/merge-patch+json", payload)
	if err != nil {
		return err
	}
	if code < 200 || code >= 300 {
		return fmt.Errorf("patch status %s HTTP %d: %s", path, code, string(body))
	}
	return nil
}
