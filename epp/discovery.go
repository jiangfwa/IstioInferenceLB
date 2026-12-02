package main

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/url"
	"os"
	"path"
	"sort"
	"strings"
	"time"
)

const (
	// inferencePoolPath is the GIE v1 CRD endpoint. v1 is GA and only supports
	// selector.matchLabels + a single targetPorts entry.
	inferencePoolPath = "/apis/inference.networking.k8s.io/v1"
	serviceAccountDir = "/var/run/secrets/kubernetes.io/serviceaccount"
	maxKubeResponse   = 8 << 20
)

// Discovery polls the InferencePool and its member pods, then publishes the
// resulting podIP:targetPort set into the registry. On any API error it keeps
// the previous endpoint set: a temporary API outage must not black-hole all
// traffic.
type Discovery struct {
	apiBase       string
	tokenFile     string
	caFile        string
	poolName      string
	poolNamespace string
	registry      *Registry
	logger        *slog.Logger
	interval      time.Duration
	client        *http.Client
	clientErr     error

	lastErr string
}

type DiscoveryConfig struct {
	APIBase       string
	TokenFile     string
	CAFile        string
	PoolName      string
	PoolNamespace string
	Interval      time.Duration
}

func NewDiscovery(cfg DiscoveryConfig, reg *Registry, logger *slog.Logger) *Discovery {
	tokenFile := cfg.TokenFile
	if tokenFile == "" {
		tokenFile = path.Join(serviceAccountDir, "token")
	}
	caFile := cfg.CAFile
	if caFile == "" {
		caFile = path.Join(serviceAccountDir, "ca.crt")
	}
	apiBase := strings.TrimRight(cfg.APIBase, "/")
	if apiBase == "" {
		apiBase = inClusterAPIBase()
	}
	ns := cfg.PoolNamespace
	if ns == "" {
		ns = serviceAccountNamespace()
	}
	interval := cfg.Interval
	if interval <= 0 {
		interval = 5 * time.Second
	}

	d := &Discovery{
		apiBase:       apiBase,
		tokenFile:     tokenFile,
		caFile:        caFile,
		poolName:      cfg.PoolName,
		poolNamespace: ns,
		registry:      reg,
		logger:        logger,
		interval:      interval,
	}
	d.client, d.clientErr = buildKubeClient(apiBase, caFile)
	return d
}

func inClusterAPIBase() string {
	host := os.Getenv("KUBERNETES_SERVICE_HOST")
	port := os.Getenv("KUBERNETES_SERVICE_PORT")
	if host == "" {
		return "https://kubernetes.default.svc"
	}
	if port == "" {
		port = "443"
	}
	return "https://" + net.JoinHostPort(host, port)
}

func serviceAccountNamespace() string {
	b, err := os.ReadFile(path.Join(serviceAccountDir, "namespace"))
	if err != nil {
		return "default"
	}
	if ns := strings.TrimSpace(string(b)); ns != "" {
		return ns
	}
	return "default"
}

func buildKubeClient(apiBase, caFile string) (*http.Client, error) {
	transport := http.DefaultTransport.(*http.Transport).Clone()
	transport.MaxIdleConnsPerHost = 8
	transport.IdleConnTimeout = 90 * time.Second
	if strings.HasPrefix(apiBase, "https://") {
		// Kubernetes mounts a CA bundle. If it is missing (local laptop run),
		// keep the client non-nil and surface the error on every request so the
		// caller logs it instead of crashing.
		pem, err := os.ReadFile(caFile)
		if err != nil {
			return &http.Client{Transport: transport, Timeout: 15 * time.Second},
				fmt.Errorf("read kube CA %s: %w", caFile, err)
		}
		pool, err := x509.SystemCertPool()
		if err != nil || pool == nil {
			pool = x509.NewCertPool()
		}
		if !pool.AppendCertsFromPEM(pem) {
			return &http.Client{Transport: transport, Timeout: 15 * time.Second},
				fmt.Errorf("parse kube CA %s: no certificates found", caFile)
		}
		transport.TLSClientConfig = &tls.Config{RootCAs: pool, MinVersion: tls.VersionTLS12}
	}
	return &http.Client{Transport: transport, Timeout: 15 * time.Second}, nil
}

// Run refreshes immediately, then every interval until ctx is cancelled.
func (d *Discovery) Run(ctx context.Context) {
	d.refreshAndLog(ctx)
	ticker := time.NewTicker(d.interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			d.refreshAndLog(ctx)
		}
	}
}

func (d *Discovery) refreshAndLog(ctx context.Context) {
	start := time.Now()
	count, err := d.Refresh(ctx)
	if err != nil {
		// Log repeated failures at debug level only; a laptop run without a
		// cluster should not fill the terminal every 5 seconds.
		if d.lastErr != err.Error() {
			d.logger.Warn("endpoint discovery failed; keeping last known endpoints",
				"pool", d.poolNamespace+"/"+d.poolName, "err", err)
			d.lastErr = err.Error()
		} else {
			d.logger.Debug("endpoint discovery still failing", "err", err)
		}
		return
	}
	if d.lastErr != "" {
		d.logger.Info("endpoint discovery recovered", "pool", d.poolNamespace+"/"+d.poolName)
		d.lastErr = ""
	}
	d.logger.Info("endpoint discovery refreshed",
		"pool", d.poolNamespace+"/"+d.poolName,
		"endpoints", count,
		"duration_ms", time.Since(start).Milliseconds())
}

// Refresh performs one pool + pods read and atomically replaces the registry
// contents. Discovery is intentionally level-triggered: pod churn is handled
// by re-listing, no watch bookkeeping needed at this scale.
func (d *Discovery) Refresh(ctx context.Context) (int, error) {
	if d.poolName == "" {
		return 0, fmt.Errorf("pool name is empty (set --pool-name)")
	}
	if d.clientErr != nil {
		return 0, d.clientErr
	}

	var pool inferencePool
	poolURL := fmt.Sprintf("%s%s/namespaces/%s/inferencepools/%s",
		d.apiBase, inferencePoolPath, url.PathEscape(d.poolNamespace), url.PathEscape(d.poolName))
	if err := d.getJSON(ctx, poolURL, &pool); err != nil {
		return 0, fmt.Errorf("get InferencePool: %w", err)
	}
	port, err := pool.targetPort()
	if err != nil {
		return 0, err
	}
	selector, err := pool.selector()
	if err != nil {
		return 0, err
	}

	var pods podList
	podsURL := fmt.Sprintf("%s/api/v1/namespaces/%s/pods?%s",
		d.apiBase, url.PathEscape(d.poolNamespace), url.Values{"labelSelector": {selector}}.Encode())
	if err := d.getJSON(ctx, podsURL, &pods); err != nil {
		return 0, fmt.Errorf("list pods: %w", err)
	}

	endpoints := make([]Endpoint, 0, len(pods.Items))
	seen := make(map[string]struct{}, len(pods.Items))
	for _, pod := range pods.Items {
		if !pod.ready() {
			continue
		}
		ep, ok := normalizeEndpoint(Endpoint{IP: pod.Status.PodIP, Port: port})
		if !ok {
			continue
		}
		if _, dup := seen[ep.Addr]; dup {
			continue
		}
		seen[ep.Addr] = struct{}{}
		endpoints = append(endpoints, ep)
	}
	sort.Slice(endpoints, func(i, j int) bool { return endpoints[i].Addr < endpoints[j].Addr })
	count := d.registry.SetEndpoints(endpoints)
	d.logger.Debug("discovery resolved endpoints",
		"selector", selector, "target_port", port, "ready_pods", count)
	return count, nil
}

func (d *Discovery) getJSON(ctx context.Context, u string, out any) error {
	// Projected service-account tokens rotate; read the file per request.
	token, err := os.ReadFile(d.tokenFile)
	if err != nil {
		return fmt.Errorf("read service-account token: %w", err)
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, u, nil)
	if err != nil {
		return err
	}
	req.Header.Set("Authorization", "Bearer "+strings.TrimSpace(string(token)))
	req.Header.Set("Accept", "application/json")
	resp, err := d.client.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(io.LimitReader(resp.Body, 2048))
		return fmt.Errorf("GET %s: status %d: %s", u, resp.StatusCode, strings.TrimSpace(string(body)))
	}
	dec := json.NewDecoder(io.LimitReader(resp.Body, maxKubeResponse))
	if err := dec.Decode(out); err != nil {
		return fmt.Errorf("decode %s: %w", u, err)
	}
	return nil
}

// Minimal shapes of the two Kubernetes objects we consume. Keeping them here
// avoids client-go and avoids a generated API dependency.

type inferencePool struct {
	Spec struct {
		Selector struct {
			MatchLabels map[string]string `json:"matchLabels"`
		} `json:"selector"`
		TargetPorts      []poolTargetPort `json:"targetPorts"`
		TargetPortNumber int32            `json:"targetPortNumber"` // legacy spelling
	} `json:"spec"`
}

type poolTargetPort struct {
	Number int32 `json:"number"`
}

func (p inferencePool) selector() (string, error) {
	labels := p.Spec.Selector.MatchLabels
	if len(labels) == 0 {
		return "", fmt.Errorf("InferencePool has an empty selector.matchLabels")
	}
	keys := make([]string, 0, len(labels))
	for k := range labels {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	parts := make([]string, 0, len(keys))
	for _, k := range keys {
		parts = append(parts, k+"="+labels[k])
	}
	return strings.Join(parts, ","), nil
}

func (p inferencePool) targetPort() (int, error) {
	for _, tp := range p.Spec.TargetPorts {
		if tp.Number > 0 && tp.Number <= 65535 {
			return int(tp.Number), nil
		}
	}
	if p.Spec.TargetPortNumber > 0 && p.Spec.TargetPortNumber <= 65535 {
		return int(p.Spec.TargetPortNumber), nil
	}
	return 0, fmt.Errorf("InferencePool has no usable targetPorts[].number")
}

type podList struct {
	Items []pod `json:"items"`
}

type pod struct {
	Metadata struct {
		Name              string `json:"name"`
		DeletionTimestamp string `json:"deletionTimestamp,omitempty"`
	} `json:"metadata"`
	Status struct {
		Phase      string `json:"phase"`
		PodIP      string `json:"podIP"`
		Conditions []struct {
			Type   string `json:"type"`
			Status string `json:"status"`
		} `json:"conditions"`
	} `json:"status"`
}

// ready filters to the endpoints the gateway may legally route to: Running,
// Ready=True, has a pod IP, and not terminating. Endpoints whose metrics scrape
// fails later are handled by the picker, not here.
func (p pod) ready() bool {
	if p.Metadata.DeletionTimestamp != "" {
		return false
	}
	if p.Status.Phase != "Running" || p.Status.PodIP == "" {
		return false
	}
	ready := false
	for _, c := range p.Status.Conditions {
		if c.Type == "Ready" {
			ready = c.Status == "True"
			break
		}
	}
	return ready
}
