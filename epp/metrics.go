package main

import (
	"net/http"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

// Metrics holds the EPP's own Prometheus instruments. They live in a private
// registry so the exposition only contains EPP series (no Go/process noise),
// which keeps the gateway dashboards and tests deterministic.
type Metrics struct {
	registry *prometheus.Registry

	Picks           prometheus.Counter
	PickErrors      prometheus.Counter
	ScrapeFailures  prometheus.Counter
	SelectedLatency prometheus.Histogram
	PicksByPriority *prometheus.CounterVec
}

func NewMetrics() *Metrics {
	reg := prometheus.NewRegistry()
	m := &Metrics{
		registry: reg,
		Picks: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "epp_picks_total",
			Help: "Total number of successful endpoint picks.",
		}),
		PickErrors: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "epp_pick_errors_total",
			Help: "Total number of pick failures (no endpoint or all overloaded).",
		}),
		ScrapeFailures: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "epp_scrape_failures_total",
			Help: "Total number of failed worker /metrics scrapes.",
		}),
		SelectedLatency: prometheus.NewHistogram(prometheus.HistogramOpts{
			Name:    "epp_selected_latency_ms",
			Help:    "Endpoint selection latency in milliseconds.",
			Buckets: []float64{0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, 25, 50, 100},
		}),
		PicksByPriority: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "epp_picks_by_priority_total",
			Help: "Total endpoint pick attempts by request priority class.",
		}, []string{"priority"}),
	}
	reg.MustRegister(m.Picks, m.PickErrors, m.ScrapeFailures, m.SelectedLatency, m.PicksByPriority)
	// Initialize the bounded label set so /metrics exposes all three series
	// at zero before the first request.
	for _, label := range []string{"high", "normal", "low"} {
		m.PicksByPriority.WithLabelValues(label).Add(0)
	}
	return m
}

// ObservePick records a pick and its latency. Errors also count as pick
// attempts only in epp_pick_errors_total, never in epp_picks_total, so
// epp_picks_total stays "successful assignments".
func (m *Metrics) ObservePick(d time.Duration, err error) {
	m.SelectedLatency.Observe(float64(d) / float64(time.Millisecond))
	if err != nil {
		m.PickErrors.Inc()
		return
	}
	m.Picks.Inc()
}

// ObservePickWithPriority records the same pick outcome plus a bounded
// priority label. It counts attempts, including 429s, so shedding of
// low-priority traffic is visible in the metric instead of disappearing into
// the error counter.
func (m *Metrics) ObservePickWithPriority(d time.Duration, err error, prio int) {
	m.ObservePick(d, err)
	m.PicksByPriority.WithLabelValues(priorityLabel(prio)).Inc()
}

// Handler returns the /metrics handler backed by this metrics instance.
func (m *Metrics) Handler() http.Handler {
	return promhttp.HandlerFor(m.registry, promhttp.HandlerOpts{
		EnableOpenMetrics: true,
	})
}
