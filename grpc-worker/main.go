// Command worker is a mock ASR gRPC worker.
//
// It serves asr.v1.AsrService on :50051 and exposes Prometheus metrics plus a
// health endpoint on :8080. Processing time is simulated from the request's
// duration_ms so a load test can run quickly (duration_ms / SPEEDUP).
package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"syscall"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	asrpb "asrlab/proto/gen"
)

// config is the worker's runtime configuration, all of it env driven.
type config struct {
	workerID       string
	speedup        float64
	maxConcurrency int
	maxQueue       int
	models         []string
	unloadedModels []string
	grpcPort       string
	httpPort       string
}

// asrWorker implements asrpb.AsrServiceServer.
//
// Concurrency model: a buffered channel of size MAX_CONCURRENCY is the only
// admission control. A request either takes a slot immediately, waits in FIFO
// order on the channel, or is rejected with ResourceExhausted once
// MAX_QUEUE waiters are already queued. Handlers do their simulated work
// synchronously; they hold a slot for the whole request/session.
type asrWorker struct {
	asrpb.UnimplementedAsrServiceServer
	cfg   config
	slots chan struct{}
}

const (
	defaultSpeedup        = 100.0
	defaultMaxConcurrency = 4
	defaultMaxQueue       = 64
	defaultModels         = "whisper-large-v3,whisper-tiny"
	defaultGRPCPort       = "50051"
	defaultHTTPPort       = "8080"
)

func main() {
	cfg := loadConfig()
	initMetrics(cfg)

	w := &asrWorker{
		cfg:   cfg,
		slots: make(chan struct{}, cfg.maxConcurrency),
	}

	grpcLis, err := net.Listen("tcp", ":"+cfg.grpcPort)
	if err != nil {
		log.Fatalf("worker: listen gRPC on :%s: %v", cfg.grpcPort, err)
	}
	httpLis, err := net.Listen("tcp", ":"+cfg.httpPort)
	if err != nil {
		_ = grpcLis.Close()
		log.Fatalf("worker: listen HTTP on :%s: %v", cfg.httpPort, err)
	}

	grpcSrv := grpc.NewServer()
	asrpb.RegisterAsrServiceServer(grpcSrv, w)

	httpSrv := &http.Server{
		Handler:           metricsMux(),
		ReadHeaderTimeout: 5 * time.Second,
	}

	errCh := make(chan error, 2)
	go func() {
		log.Printf("worker: gRPC listening on :%s", cfg.grpcPort)
		if err := grpcSrv.Serve(grpcLis); err != nil && !errors.Is(err, grpc.ErrServerStopped) {
			errCh <- fmt.Errorf("grpc serve: %w", err)
		}
	}()
	go func() {
		log.Printf("worker: HTTP listening on :%s (/metrics, /healthz)", cfg.httpPort)
		if err := httpSrv.Serve(httpLis); err != nil && !errors.Is(err, http.ErrServerClosed) {
			errCh <- fmt.Errorf("http serve: %w", err)
		}
	}()

	log.Printf("worker: id=%q speedup=%g max_concurrency=%d max_queue=%d models=%v unloaded=%v",
		cfg.workerID, cfg.speedup, cfg.maxConcurrency, cfg.maxQueue, cfg.models, cfg.unloadedModels)

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	select {
	case <-ctx.Done():
		log.Printf("worker: shutting down")
	case err := <-errCh:
		log.Printf("worker: %v", err)
	}

	shutdownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := httpSrv.Shutdown(shutdownCtx); err != nil {
		log.Printf("worker: HTTP shutdown: %v", err)
	}
	stopped := make(chan struct{})
	go func() {
		grpcSrv.GracefulStop()
		close(stopped)
	}()
	select {
	case <-stopped:
	case <-shutdownCtx.Done():
		grpcSrv.Stop()
	}
	log.Printf("worker: stopped")
}

// Transcribe simulates one unary transcription. Processing time is
// duration_ms / SPEEDUP, and the request occupies a concurrency slot while it
// runs.
func (w *asrWorker) Transcribe(ctx context.Context, req *asrpb.TranscribeRequest) (*asrpb.TranscribeResponse, error) {
	if err := w.acquire(ctx); err != nil {
		return nil, err
	}
	defer w.release()

	activeUnary.Add(1)
	defer activeUnary.Add(-1)

	start := time.Now()
	if err := sleepCtx(ctx, w.simulatedDuration(req.GetDurationMs())); err != nil {
		return nil, status.FromContextError(err).Err()
	}
	elapsed := time.Since(start)
	requestDurationSeconds.Observe(elapsed.Seconds())

	durMs := effectiveDurationMs(req.GetDurationMs())
	lang := req.GetLanguage()
	if lang == "" {
		lang = "auto"
	}
	return &asrpb.TranscribeResponse{
		Text:      fmt.Sprintf("mock transcript: %d ms of %s audio (lang=%s)", durMs, req.GetModel(), lang),
		Model:     req.GetModel(),
		Worker:    w.cfg.workerID,
		ElapsedMs: elapsed.Milliseconds(),
	}, nil
}

// StreamTranscribe processes each incoming chunk for duration_ms / SPEEDUP and
// replies with exactly one TranscriptChunk per received chunk; the reply for
// the final chunk carries final=true.
//
// To know which chunk is final, the handler reads one chunk ahead before
// sending a reply. Clients must therefore pipeline chunks and call CloseSend
// when done (the normal pattern for a bidi stream); a strictly ping-pong client
// that waits for a reply before sending the next chunk would deadlock.
func (w *asrWorker) StreamTranscribe(stream grpc.BidiStreamingServer[asrpb.AudioChunk, asrpb.TranscriptChunk]) error {
	ctx := stream.Context()
	if err := w.acquire(ctx); err != nil {
		return err
	}
	defer w.release()

	activeStreams.Add(1)
	defer activeStreams.Add(-1)

	sessionStart := time.Now()
	defer func() {
		requestDurationSeconds.Observe(time.Since(sessionStart).Seconds())
	}()

	cur, err := stream.Recv()
	if errors.Is(err, io.EOF) {
		return nil
	}
	if err != nil {
		return err
	}

	for idx := 0; ; idx++ {
		if err := sleepCtx(ctx, w.simulatedDuration(cur.GetDurationMs())); err != nil {
			return status.FromContextError(err).Err()
		}

		next, recvErr := stream.Recv()
		final := errors.Is(recvErr, io.EOF)
		if recvErr != nil && !final {
			return recvErr
		}

		reply := &asrpb.TranscriptChunk{
			Text:   fmt.Sprintf("chunk %d: %d ms", idx, effectiveDurationMs(cur.GetDurationMs())),
			Final:  final,
			Worker: w.cfg.workerID,
		}
		if sendErr := stream.Send(reply); sendErr != nil {
			return sendErr
		}
		if final {
			return nil
		}
		cur = next
	}
}

// acquire reserves a concurrency slot, queueing while all slots are busy. It
// rejects the request with ResourceExhausted when the queue is full. ctx
// cancellation while queued drops the request without touching the queue gauge.
func (w *asrWorker) acquire(ctx context.Context) error {
	select {
	case w.slots <- struct{}{}:
		return nil
	default:
	}

	if queued := queueDepth.Add(1); queued > int64(w.cfg.maxQueue) {
		queueDepth.Add(-1)
		return status.Errorf(codes.ResourceExhausted,
			"worker %s: queue full (max_queue=%d, max_concurrency=%d)", w.cfg.workerID, w.cfg.maxQueue, w.cfg.maxConcurrency)
	}
	defer queueDepth.Add(-1)

	select {
	case w.slots <- struct{}{}:
		return nil
	case <-ctx.Done():
		return status.FromContextError(ctx.Err()).Err()
	}
}

func (w *asrWorker) release() {
	<-w.slots
}

// simulatedDuration maps an audio duration onto wall-clock processing time.
// duration_ms <= 0 is treated as 1000 ms.
func (w *asrWorker) simulatedDuration(ms int32) time.Duration {
	d := time.Duration(float64(effectiveDurationMs(ms)) / w.cfg.speedup * float64(time.Millisecond))
	if d < 0 {
		return 0
	}
	return d
}

func effectiveDurationMs(ms int32) int32 {
	if ms <= 0 {
		return 1000
	}
	return ms
}

// sleepCtx sleeps for d but returns early when ctx is cancelled.
func sleepCtx(ctx context.Context, d time.Duration) error {
	if d <= 0 {
		return nil
	}
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-t.C:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func loadConfig() config {
	speedup := envFloat("SPEEDUP", defaultSpeedup)
	if speedup <= 0 {
		log.Printf("worker: invalid SPEEDUP=%v, using %g", speedup, defaultSpeedup)
		speedup = defaultSpeedup
	}

	maxConcurrency := envInt("MAX_CONCURRENCY", defaultMaxConcurrency)
	if maxConcurrency < 1 {
		log.Printf("worker: invalid MAX_CONCURRENCY=%d, using 1", maxConcurrency)
		maxConcurrency = 1
	}

	maxQueue := envInt("MAX_QUEUE", defaultMaxQueue)
	if maxQueue < 0 {
		log.Printf("worker: invalid MAX_QUEUE=%d, using %d", maxQueue, defaultMaxQueue)
		maxQueue = defaultMaxQueue
	}

	id := strings.TrimSpace(os.Getenv("WORKER_ID"))
	if id == "" {
		hostname, err := os.Hostname()
		if err != nil || strings.TrimSpace(hostname) == "" {
			id = "worker-unknown"
		} else {
			id = hostname
		}
	}

	models := splitList(envOr("MODELS", defaultModels))
	if len(models) == 0 {
		models = splitList(defaultModels)
	}

	return config{
		workerID:       id,
		speedup:        speedup,
		maxConcurrency: maxConcurrency,
		maxQueue:       maxQueue,
		models:         models,
		unloadedModels: splitList(os.Getenv("UNLOADED_MODELS")),
		grpcPort:       envOr("GRPC_PORT", defaultGRPCPort),
		httpPort:       envOr("HTTP_PORT", defaultHTTPPort),
	}
}

func envOr(name, def string) string {
	if v := strings.TrimSpace(os.Getenv(name)); v != "" {
		return v
	}
	return def
}

func envInt(name string, def int) int {
	raw := strings.TrimSpace(os.Getenv(name))
	if raw == "" {
		return def
	}
	v, err := strconv.Atoi(raw)
	if err != nil {
		log.Printf("worker: invalid %s=%q, using %d", name, raw, def)
		return def
	}
	return v
}

func envFloat(name string, def float64) float64 {
	raw := strings.TrimSpace(os.Getenv(name))
	if raw == "" {
		return def
	}
	v, err := strconv.ParseFloat(raw, 64)
	if err != nil {
		log.Printf("worker: invalid %s=%q, using %g", name, raw, def)
		return def
	}
	return v
}

func splitList(raw string) []string {
	parts := strings.Split(raw, ",")
	out := make([]string, 0, len(parts))
	seen := make(map[string]struct{}, len(parts))
	for _, p := range parts {
		p = strings.TrimSpace(p)
		if p == "" {
			continue
		}
		if _, dup := seen[p]; dup {
			continue
		}
		seen[p] = struct{}{}
		out = append(out, p)
	}
	return out
}
