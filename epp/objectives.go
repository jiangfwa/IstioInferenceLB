package main

import (
	"context"
	"fmt"
	"log/slog"
	"net/url"
	"sync"
	"time"
)

const (
	// inferenceObjectivePath is the CRD version actually installed in the
	// cluster. The proposal docs mention v1alpha1, but this bundle serves
	// v1alpha2 only.
	inferenceObjectivePath = "/apis/inference.networking.x-k8s.io/v1alpha2"
	objectiveRefreshPeriod = 5 * time.Second
)

// ObjectiveCache resolves an InferenceObjective name to its numeric priority.
// It deliberately keeps the previous map when the API read fails: a short
// control-plane outage must not silently turn every realtime request back into
// normal priority.
type ObjectiveCache struct {
	// api reuses Discovery's service-account transport, CA handling, and
	// per-request token read. Only getJSON is used.
	api       *Discovery
	namespace string
	logger    *slog.Logger
	interval  time.Duration

	mu         sync.RWMutex
	priorities map[string]int
	lastErr    string
}

// NewObjectiveCache builds a cache for the configured namespace. It uses the
// same in-cluster defaults as discovery, and never panics when the CA or token
// mount is absent (local laptop run): Refresh returns the error instead.
func NewObjectiveCache(cfg DiscoveryConfig, logger *slog.Logger) *ObjectiveCache {
	if logger == nil {
		logger = slog.Default()
	}
	api := NewDiscovery(cfg, nil, logger)
	ns := cfg.PoolNamespace
	if ns == "" {
		ns = api.poolNamespace
	}
	interval := cfg.Interval
	if interval <= 0 {
		interval = objectiveRefreshPeriod
	}
	return &ObjectiveCache{
		api:        api,
		namespace:  ns,
		logger:     logger,
		interval:   interval,
		priorities: make(map[string]int),
	}
}

// Run refreshes immediately, then every interval until ctx is cancelled.
func (c *ObjectiveCache) Run(ctx context.Context) {
	c.refreshAndLog(ctx)
	ticker := time.NewTicker(c.interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			c.refreshAndLog(ctx)
		}
	}
}

func (c *ObjectiveCache) refreshAndLog(ctx context.Context) {
	start := time.Now()
	count, err := c.Refresh(ctx)
	if err != nil {
		// Keep the same log discipline as endpoint discovery: one warning for
		// a new failure, debug for repeats, info on recovery.
		if c.lastErr != err.Error() {
			c.logger.Warn("inference objectives refresh failed; keeping last known priorities",
				"namespace", c.namespace, "err", err)
			c.lastErr = err.Error()
		} else {
			c.logger.Debug("inference objectives refresh still failing", "err", err)
		}
		return
	}
	if c.lastErr != "" {
		c.logger.Info("inference objectives refresh recovered", "namespace", c.namespace)
		c.lastErr = ""
	}
	c.logger.Debug("inference objectives refreshed",
		"namespace", c.namespace,
		"objectives", count,
		"duration_ms", time.Since(start).Milliseconds())
}

// Refresh lists all InferenceObjectives in the namespace and atomically
// replaces the name -> priority map. On error the old map is untouched.
func (c *ObjectiveCache) Refresh(ctx context.Context) (int, error) {
	if c == nil || c.api == nil {
		return 0, fmt.Errorf("objective cache is not configured")
	}
	if c.api.clientErr != nil {
		return 0, c.api.clientErr
	}

	var list inferenceObjectiveList
	u := fmt.Sprintf("%s%s/namespaces/%s/inferenceobjectives",
		c.api.apiBase, inferenceObjectivePath, url.PathEscape(c.namespace))
	if err := c.api.getJSON(ctx, u, &list); err != nil {
		return 0, fmt.Errorf("list InferenceObjectives: %w", err)
	}

	next := make(map[string]int, len(list.Items))
	for _, item := range list.Items {
		if item.Metadata.Name == "" {
			continue
		}
		next[item.Metadata.Name] = item.priority()
	}
	c.mu.Lock()
	c.priorities = next
	c.mu.Unlock()
	return len(next), nil
}

// Priority returns 0 for an empty/unknown objective. Missing means "normal"
// rather than an error: a client may name an objective that has not been
// created yet, and failing the request then would be worse than normal class.
func (c *ObjectiveCache) Priority(name string) int {
	if c == nil || name == "" {
		return 0
	}
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.priorities[name]
}

// Len is used by tests and the refresh log.
func (c *ObjectiveCache) Len() int {
	if c == nil {
		return 0
	}
	c.mu.RLock()
	defer c.mu.RUnlock()
	return len(c.priorities)
}

// replace is a small test seam; production code only goes through Refresh.
func (c *ObjectiveCache) replace(priorities map[string]int) {
	c.mu.Lock()
	c.priorities = priorities
	c.mu.Unlock()
}

// The API shape is intentionally tiny and hand-decoded: adding client-go just
// for one list call would pull a large dependency into a header-only service.
type inferenceObjectiveList struct {
	Items []inferenceObjective `json:"items"`
}

type inferenceObjective struct {
	Metadata struct {
		Name string `json:"name"`
	} `json:"metadata"`
	Spec struct {
		PoolRef struct {
			Name string `json:"name"`
		} `json:"poolRef"`
		// v1alpha2 defines spec.priority as an optional integer. Unset means 0
		// per the CRD description, so no name-based guessing is needed.
		Priority *int64 `json:"priority"`
	} `json:"spec"`
}

func (o inferenceObjective) priority() int {
	if o.Spec.Priority == nil {
		return 0
	}
	return int(*o.Spec.Priority)
}
