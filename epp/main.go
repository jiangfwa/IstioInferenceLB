package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"syscall"
	"time"

	extprocv3 "github.com/envoyproxy/go-control-plane/envoy/service/ext_proc/v3"
	"google.golang.org/grpc"
)

func main() {
	weights := DefaultWeights()
	weights.Queue = envFloat("EPP_W_QUEUE", weights.Queue)
	weights.Active = envFloat("EPP_W_ACTIVE", weights.Active)
	weights.GPU = envFloat("EPP_W_GPU", weights.GPU)
	weights.Model = envFloat("EPP_W_MODEL", weights.Model)

	var (
		extProcPort    = flag.Int("port", 9002, "ext_proc gRPC listen port")
		metricsPort    = flag.Int("metrics-port", 9090, "Prometheus /metrics listen port")
		poolName       = flag.String("pool-name", "asr-pool", "InferencePool name to discover (empty disables discovery)")
		poolNamespace  = flag.String("pool-namespace", "asrlab", "InferencePool namespace (empty uses the pod's service-account namespace)")
		scrapeInterval = flag.Duration("scrape-interval", time.Second, "worker /metrics scrape interval")
		discoveryEvery = flag.Duration("discovery-interval", 5*time.Second, "InferencePool/pod re-list interval")
		overloadQueue  = flag.Int("overload-queue", 48, "queue depth above which an endpoint is considered overloaded")
		kubeAPI        = flag.String("kube-api", "", "Kubernetes API base URL (default: in-cluster service env)")
		kubeTokenFile  = flag.String("kube-token-file", "", "service-account token path (default: in-cluster mount)")
		kubeCAFile     = flag.String("kube-ca-file", "", "service-account CA path (default: in-cluster mount)")
		logLevel       = flag.String("log-level", "info", "log level: debug, info, warn, error")
	)
	flag.Float64Var(&weights.Queue, "w-queue", weights.Queue, "queue depth weight")
	flag.Float64Var(&weights.Active, "w-active", weights.Active, "active requests/streams weight")
	flag.Float64Var(&weights.GPU, "w-gpu", weights.GPU, "GPU memory ratio weight")
	flag.Float64Var(&weights.Model, "w-model", weights.Model, "model-not-loaded penalty weight")
	flag.Parse()

	level := slog.LevelInfo
	if err := level.UnmarshalText([]byte(*logLevel)); err != nil {
		fmt.Fprintf(os.Stderr, "invalid --log-level %q: %v\n", *logLevel, err)
		os.Exit(2)
	}
	logger := slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: level}))

	if err := validateConfig(*extProcPort, *metricsPort, *scrapeInterval, *discoveryEvery, *overloadQueue, weights); err != nil {
		logger.Error("invalid configuration", "err", err)
		os.Exit(2)
	}

	registry := NewRegistry()
	picker := NewPicker(registry, weights, *overloadQueue)
	m := NewMetrics()
	scraper := NewScraper(registry, m, logger, *scrapeInterval)

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	runCtx, cancel := context.WithCancel(ctx)
	defer cancel()

	go scraper.Run(runCtx)
	var objectives *ObjectiveCache
	if *poolName == "" {
		logger.Warn("--pool-name is empty: discovery disabled, only metadata subsets will be routable")
	} else {
		disc := NewDiscovery(DiscoveryConfig{
			APIBase:       *kubeAPI,
			TokenFile:     *kubeTokenFile,
			CAFile:        *kubeCAFile,
			PoolName:      *poolName,
			PoolNamespace: *poolNamespace,
			Interval:      *discoveryEvery,
		}, registry, logger)
		logger.Info("endpoint discovery enabled",
			"pool", *poolName, "namespace", *poolNamespace, "interval", *discoveryEvery)
		go disc.Run(runCtx)

		objectives = NewObjectiveCache(DiscoveryConfig{
			APIBase:       *kubeAPI,
			TokenFile:     *kubeTokenFile,
			CAFile:        *kubeCAFile,
			PoolName:      *poolName,
			PoolNamespace: *poolNamespace,
			Interval:      objectiveRefreshPeriod,
		}, logger)
		logger.Info("InferenceObjective priority cache enabled",
			"namespace", *poolNamespace, "interval", objectiveRefreshPeriod)
		go objectives.Run(runCtx)
	}

	metricsSrv := &http.Server{
		Addr:              net.JoinHostPort("", strconv.Itoa(*metricsPort)),
		Handler:           metricsMux(m),
		ReadHeaderTimeout: 5 * time.Second,
	}
	grpcServer := grpc.NewServer()
	extProcServer := NewExtProcServer(picker, m, logger)
	if objectives != nil {
		extProcServer.WithObjectives(objectives)
	}
	extprocv3.RegisterExternalProcessorServer(grpcServer, extProcServer)

	errCh := make(chan error, 2)
	go func() {
		logger.Info("metrics server listening", "addr", metricsSrv.Addr)
		if err := metricsSrv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			errCh <- fmt.Errorf("metrics server: %w", err)
		}
	}()

	lis, err := net.Listen("tcp", net.JoinHostPort("", strconv.Itoa(*extProcPort)))
	if err != nil {
		logger.Error("cannot listen for ext_proc", "port", *extProcPort, "err", err)
		os.Exit(1)
	}
	go func() {
		logger.Info("ext_proc gRPC server listening", "addr", lis.Addr().String(),
			"weights", fmt.Sprintf("queue=%.2f active=%.2f gpu=%.2f model=%.2f",
				weights.Queue, weights.Active, weights.GPU, weights.Model),
			"overload_queue", *overloadQueue)
		if err := grpcServer.Serve(lis); err != nil && !errors.Is(err, grpc.ErrServerStopped) {
			errCh <- fmt.Errorf("ext_proc server: %w", err)
		}
	}()

	select {
	case <-runCtx.Done():
		logger.Info("shutdown signal received")
	case err := <-errCh:
		logger.Error("server failed", "err", err)
	}
	cancel()
	stop()

	shutdownCtx, shutdownCancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer shutdownCancel()
	if err := metricsSrv.Shutdown(shutdownCtx); err != nil {
		logger.Warn("metrics server shutdown", "err", err)
	}

	stopped := make(chan struct{})
	go func() {
		grpcServer.GracefulStop()
		close(stopped)
	}()
	select {
	case <-stopped:
	case <-shutdownCtx.Done():
		// Long-lived ext_proc bidi streams can keep GracefulStop waiting
		// forever; a hard stop is correct once the grace window expires.
		logger.Warn("graceful gRPC shutdown timed out; forcing stop")
		grpcServer.Stop()
	}
	logger.Info("stopped")
}

func validateConfig(extProcPort, metricsPort int, scrapeInterval, discoveryEvery time.Duration, overloadQueue int, weights Weights) error {
	if extProcPort <= 0 || extProcPort > 65535 {
		return fmt.Errorf("--port must be 1..65535, got %d", extProcPort)
	}
	if metricsPort <= 0 || metricsPort > 65535 {
		return fmt.Errorf("--metrics-port must be 1..65535, got %d", metricsPort)
	}
	if scrapeInterval <= 0 {
		return fmt.Errorf("--scrape-interval must be positive, got %s", scrapeInterval)
	}
	if discoveryEvery <= 0 {
		return fmt.Errorf("--discovery-interval must be positive, got %s", discoveryEvery)
	}
	if overloadQueue < 0 {
		return fmt.Errorf("--overload-queue must be >= 0, got %d", overloadQueue)
	}
	if weights.Queue < 0 || weights.Active < 0 || weights.GPU < 0 || weights.Model < 0 {
		return fmt.Errorf("weights must be >= 0, got %+v", weights)
	}
	return nil
}

func metricsMux(m *Metrics) http.Handler {
	mux := http.NewServeMux()
	mux.Handle("/metrics", m.Handler())
	mux.HandleFunc("/healthz", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/plain; charset=utf-8")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("ok\n"))
	})
	return mux
}

func envFloat(name string, def float64) float64 {
	raw := os.Getenv(name)
	if raw == "" {
		return def
	}
	v, err := strconv.ParseFloat(raw, 64)
	if err != nil {
		return def
	}
	return v
}
