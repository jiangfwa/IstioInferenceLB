package main

import (
	"io"
	"net/http"
	"sync/atomic"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

// Live state backing the gauges. Keeping it in atomics means the scrape always
// reports the exact current value instead of a separately maintained copy.
var (
	activeUnary   atomic.Int64
	activeStreams atomic.Int64
	queueDepth    atomic.Int64
	maxConc       atomic.Int64
)

var (
	requestDurationSeconds = prometheus.NewHistogram(prometheus.HistogramOpts{
		Name:    "asr_request_duration_seconds",
		Help:    "Simulated ASR processing time in seconds (unary requests and streaming sessions).",
		Buckets: prometheus.DefBuckets,
	})

	modelLoaded = prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Name: "asr_model_loaded",
		Help: "Whether the model is loaded on this worker: 1 loaded, 0 unloaded.",
	}, []string{"model"})
)

// initMetrics wires the contract metrics into the default Prometheus registry.
func initMetrics(cfg config) {
	maxConc.Store(int64(cfg.maxConcurrency))

	prometheus.MustRegister(
		prometheus.NewGaugeFunc(prometheus.GaugeOpts{
			Name: "asr_active_requests",
			Help: "Number of unary transcription requests currently being processed.",
		}, func() float64 { return float64(activeUnary.Load()) }),
		prometheus.NewGaugeFunc(prometheus.GaugeOpts{
			Name: "asr_active_streams",
			Help: "Number of streaming transcription sessions currently in progress.",
		}, func() float64 { return float64(activeStreams.Load()) }),
		prometheus.NewGaugeFunc(prometheus.GaugeOpts{
			Name: "asr_queue_depth",
			Help: "Number of requests waiting for a concurrency slot.",
		}, func() float64 { return float64(queueDepth.Load()) }),
		prometheus.NewGaugeFunc(prometheus.GaugeOpts{
			Name: "asr_gpu_mem_ratio",
			Help: "Simulated GPU memory usage ratio in [0,1], derived from current load.",
		}, gpuMemRatio),
		requestDurationSeconds,
		modelLoaded,
	)

	unloaded := make(map[string]struct{}, len(cfg.unloadedModels))
	for _, m := range cfg.unloadedModels {
		unloaded[m] = struct{}{}
	}
	seen := make(map[string]struct{}, len(cfg.models))
	for _, m := range cfg.models {
		v := 1.0
		if _, off := unloaded[m]; off {
			v = 0
		}
		modelLoaded.WithLabelValues(m).Set(v)
		seen[m] = struct{}{}
	}
	for _, m := range cfg.unloadedModels {
		if _, ok := seen[m]; ok {
			continue
		}
		modelLoaded.WithLabelValues(m).Set(0)
		seen[m] = struct{}{}
	}
}

// gpuMemRatio implements 0.15 + 0.8*(active+streams)/MAX_CONCURRENCY, capped
// at 1.0.
func gpuMemRatio() float64 {
	concurrency := maxConc.Load()
	if concurrency < 1 {
		concurrency = 1
	}
	busy := activeUnary.Load() + activeStreams.Load()
	ratio := 0.15 + 0.8*float64(busy)/float64(concurrency)
	if ratio > 1 {
		ratio = 1
	}
	return ratio
}

// metricsMux serves the Prometheus scrape endpoint and the liveness endpoint.
func metricsMux() http.Handler {
	mux := http.NewServeMux()
	mux.Handle("/metrics", promhttp.Handler())
	mux.HandleFunc("/healthz", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/plain; charset=utf-8")
		w.WriteHeader(http.StatusOK)
		_, _ = io.WriteString(w, "ok\n")
	})
	return mux
}
