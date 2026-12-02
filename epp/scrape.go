package main

import (
	"bufio"
	"context"
	"fmt"
	"io"
	"log/slog"
	"math"
	"net"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"time"
)

// Worker metrics paths and ports are fixed by CONTRACTS.md: workers expose
// /metrics on :8080 independently of the gRPC target port used for routing.
const workerMetricsPort = 8080

// Scraper polls every discovered worker's /metrics endpoint and writes the
// parsed values into the shared registry.
type Scraper struct {
	registry *Registry
	metrics  *Metrics
	logger   *slog.Logger
	interval time.Duration
	port     int
	client   *http.Client
	parallel int
	timeout  time.Duration
}

func NewScraper(reg *Registry, metrics *Metrics, logger *slog.Logger, interval time.Duration) *Scraper {
	timeout := interval * 4 / 5
	if timeout > 800*time.Millisecond {
		timeout = 800 * time.Millisecond
	}
	if timeout < 50*time.Millisecond {
		timeout = 50 * time.Millisecond
	}
	return &Scraper{
		registry: reg,
		metrics:  metrics,
		logger:   logger,
		interval: interval,
		port:     workerMetricsPort,
		timeout:  timeout,
		parallel: 32,
		client: &http.Client{
			Transport: &http.Transport{
				MaxIdleConns:        128,
				MaxIdleConnsPerHost: 4,
				IdleConnTimeout:     30 * time.Second,
			},
		},
	}
}

func (s *Scraper) Run(ctx context.Context) {
	s.scrapeAll(ctx)
	ticker := time.NewTicker(s.interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			s.scrapeAll(ctx)
		}
	}
}

func (s *Scraper) scrapeAll(ctx context.Context) {
	snapshots := s.registry.List()
	if len(snapshots) == 0 {
		return
	}
	sem := make(chan struct{}, s.parallel)
	var wg sync.WaitGroup
	for _, snap := range snapshots {
		wg.Add(1)
		go func(snap Snapshot) {
			defer wg.Done()
			select {
			case sem <- struct{}{}:
				defer func() { <-sem }()
			case <-ctx.Done():
				return
			}
			s.scrapeOne(ctx, snap)
		}(snap)
	}
	wg.Wait()
}

func (s *Scraper) scrapeOne(ctx context.Context, snap Snapshot) {
	reqCtx, cancel := context.WithTimeout(ctx, s.timeout)
	defer cancel()

	url := "http://" + net.JoinHostPort(snap.IP, strconv.Itoa(s.port)) + "/metrics"
	req, err := http.NewRequestWithContext(reqCtx, http.MethodGet, url, nil)
	if err != nil {
		s.fail(snap, err)
		return
	}
	resp, err := s.client.Do(req)
	if err != nil {
		s.fail(snap, fmt.Errorf("GET %s: %w", url, err))
		return
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(io.LimitReader(resp.Body, 1024))
		s.fail(snap, fmt.Errorf("GET %s: status %d: %s", url, resp.StatusCode, strings.TrimSpace(string(body))))
		return
	}

	parsed, err := parseWorkerMetrics(io.LimitReader(resp.Body, 1<<20))
	if err != nil {
		s.fail(snap, fmt.Errorf("parse %s: %w", url, err))
		return
	}

	now := time.Now()
	updated := snap
	updated.QueueDepth = parsed.QueueDepth
	updated.ActiveRequests = parsed.ActiveRequests
	updated.ActiveStreams = parsed.ActiveStreams
	updated.GPUMemRatio = parsed.GPUMemRatio
	updated.ModelLoaded = parsed.ModelLoaded
	updated.Healthy = true
	updated.Scraped = true
	updated.ScrapedAt = now
	updated.LastError = ""
	if s.registry.Update(updated) && !snap.Healthy {
		s.logger.Info("worker metrics recovered", "endpoint", snap.Addr)
	}
}

func (s *Scraper) fail(snap Snapshot, err error) {
	s.metrics.ScrapeFailures.Inc()
	found, wasHealthy := s.registry.MarkFailure(snap.Addr, err, time.Now())
	s.logger.Debug("worker metrics scrape failed", "endpoint", snap.Addr, "err", err)
	if found && wasHealthy {
		s.logger.Warn("worker metrics became unhealthy", "endpoint", snap.Addr, "err", err)
	}
}

type workerMetrics struct {
	QueueDepth     float64
	ActiveRequests float64
	ActiveStreams  float64
	GPUMemRatio    float64
	ModelLoaded    bool
}

// parseWorkerMetrics parses the Prometheus text exposition format by hand. We
// only need five gauges, so pulling in a parser dependency would be overkill.
// queue_depth is required: a 200 response without it is treated as a failed
// scrape rather than silently scoring the worker as idle.
func parseWorkerMetrics(r io.Reader) (workerMetrics, error) {
	var out workerMetrics
	foundQueue := false
	scanner := bufio.NewScanner(r)
	scanner.Buffer(make([]byte, 0, 64*1024), 1<<20)
	for scanner.Scan() {
		line := strings.TrimSpace(scanner.Text())
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		fields := strings.Fields(line)
		if len(fields) < 2 {
			continue
		}
		name := fields[0]
		if i := strings.IndexByte(name, '{'); i >= 0 {
			name = name[:i]
		}
		value, err := strconv.ParseFloat(fields[1], 64)
		if err != nil || math.IsNaN(value) || math.IsInf(value, 0) {
			continue
		}
		switch name {
		case "asr_queue_depth":
			out.QueueDepth = math.Max(out.QueueDepth, value)
			foundQueue = true
		case "asr_active_requests":
			out.ActiveRequests = math.Max(out.ActiveRequests, value)
		case "asr_active_streams":
			out.ActiveStreams = math.Max(out.ActiveStreams, value)
		case "asr_gpu_mem_ratio":
			out.GPUMemRatio = math.Max(out.GPUMemRatio, value)
		case "asr_model_loaded":
			if value > 0.5 {
				out.ModelLoaded = true
			}
		}
	}
	if err := scanner.Err(); err != nil {
		return workerMetrics{}, err
	}
	if !foundQueue {
		return workerMetrics{}, fmt.Errorf("asr_queue_depth not found in /metrics output")
	}
	return out, nil
}
