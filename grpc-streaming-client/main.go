// Command grpc-streaming-client drives concurrent bidirectional
// asr.v1.AsrService.StreamTranscribe sessions. Each session sends -chunks
// audio chunks of -chunk-ms and waits for the final transcript; workers run
// sessions back to back for -duration. It reports time-to-first-transcript,
// end-to-end session latency, gRPC error classes, and worker distribution.
package main

import (
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"math"
	"math/rand/v2"
	"net"
	"os"
	"os/signal"
	"sort"
	"sync"
	"sync/atomic"
	"syscall"
	"text/tabwriter"
	"time"

	asrpb "asrlab/proto/gen"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/connectivity"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
)

// bytesPerMs is the fake payload size: 8 bytes of audio per millisecond.
const bytesPerMs = 8

// retryBackoff keeps a failing worker from spinning hot against a dead peer.
const retryBackoff = 100 * time.Millisecond

type config struct {
	addr          string
	streams       int
	duration      time.Duration
	chunkMs       int
	chunks        int
	insecure      bool
	jsonOut       bool
	realtime      bool
	streamTimeout time.Duration
}

type sessionResult struct {
	firstByte time.Duration // time to first transcript chunk; -1 if none
	e2e       time.Duration
	code      string
	msg       string
	worker    string
	chunks    int64
	msgs      int
	ok        bool
	// cut marks a session that was still open when the run window ended (or
	// when the process got a signal), so it is reported as aborted instead of
	// as a server failure.
	cut bool
}

type collector struct {
	mu  sync.Mutex
	all []sessionResult
}

func (c *collector) add(rs []sessionResult) {
	c.mu.Lock()
	c.all = append(c.all, rs...)
	c.mu.Unlock()
}

type latencyJSON struct {
	Count int     `json:"count"`
	Mean  float64 `json:"mean"`
	P50   float64 `json:"p50"`
	P95   float64 `json:"p95"`
	P99   float64 `json:"p99"`
}

type workerJSON struct {
	Count int     `json:"count"`
	Share float64 `json:"share"`
}

type summaryJSON struct {
	Addr           string                `json:"addr"`
	Streams        int                   `json:"streams"`
	ChunkMS        int                   `json:"chunk_ms"`
	Chunks         int                   `json:"chunks"`
	Realtime       bool                  `json:"realtime"`
	DurationSec    float64               `json:"duration_s"`
	ElapsedSec     float64               `json:"elapsed_s"`
	Sessions       int                   `json:"sessions"`
	OK             int                   `json:"ok"`
	Failed         int                   `json:"failed"`
	Aborted        int                   `json:"aborted"`
	FailureRate    float64               `json:"failure_rate"`
	Errors         map[string]int        `json:"errors"`
	ChunksSent     int64                 `json:"chunks_sent"`
	Transcripts    int                   `json:"transcripts_recv"`
	SessionsPerSec float64               `json:"sessions_per_sec"`
	FirstByteMS    latencyJSON           `json:"first_byte_ms"`
	E2EMS          latencyJSON           `json:"e2e_ms"`
	Workers        map[string]workerJSON `json:"workers"`
	Interrupted    bool                  `json:"interrupted"`
}

func main() {
	var cfg config
	flag.StringVar(&cfg.addr, "addr", "localhost:50051", "gRPC address of the ASR worker")
	flag.IntVar(&cfg.streams, "streams", 10, "number of concurrent bidi streams")
	flag.DurationVar(&cfg.duration, "duration", 60*time.Second, "load duration; workers restart sessions until it ends")
	flag.IntVar(&cfg.chunkMs, "chunk-ms", 500, "synthetic audio duration per chunk in ms")
	flag.IntVar(&cfg.chunks, "chunks", 20, "audio chunks sent per stream")
	flag.BoolVar(&cfg.insecure, "insecure", true, "use plaintext gRPC (no TLS)")
	flag.BoolVar(&cfg.jsonOut, "json", false, "print exactly one JSON line instead of tables")
	flag.BoolVar(&cfg.realtime, "realtime", false, "pace chunk sends at -chunk-ms like live audio")
	flag.DurationVar(&cfg.streamTimeout, "stream-timeout", 30*time.Second, "per-session timeout cap; 0 = only the run deadline")
	flag.Parse()

	if err := run(cfg); err != nil {
		fmt.Fprintf(os.Stderr, "grpc-streaming-client: %v\n", err)
		os.Exit(1)
	}
}

func validate(cfg config) error {
	switch {
	case cfg.addr == "":
		return fmt.Errorf("-addr must not be empty")
	case cfg.streams < 1:
		return fmt.Errorf("-streams must be >= 1")
	case cfg.duration <= 0:
		return fmt.Errorf("-duration must be > 0")
	case cfg.chunkMs <= 0:
		return fmt.Errorf("-chunk-ms must be > 0")
	case cfg.chunks < 1:
		return fmt.Errorf("-chunks must be >= 1")
	}
	return nil
}

func run(cfg config) error {
	if err := validate(cfg); err != nil {
		return err
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	cc, err := dial(cfg.addr, cfg.insecure)
	if err != nil {
		return err
	}
	defer cc.Close()

	client := asrpb.NewAsrServiceClient(cc)
	started := time.Now()
	deadline := started.Add(cfg.duration)

	col := &collector{}
	var wg sync.WaitGroup
	for i := 0; i < cfg.streams; i++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			runStreamWorker(ctx, client, cfg, deadline, col, id)
		}(i)
	}
	wg.Wait()
	elapsed := time.Since(started)

	st := summarize(col.all, elapsed, ctx.Err() != nil)
	if cfg.jsonOut {
		return printJSON(cfg, st)
	}
	printReport(cfg, st)
	return nil
}

func runStreamWorker(ctx context.Context, client asrpb.AsrServiceClient, cfg config, deadline time.Time, col *collector, id int) {
	rng := rand.New(rand.NewPCG(uint64(id)+1, uint64(time.Now().UnixNano())))
	audio := make([]byte, cfg.chunkMs*bytesPerMs)
	local := make([]sessionResult, 0, 64)

	for ctx.Err() == nil && time.Now().Before(deadline) {
		res := runSession(ctx, client, cfg, deadline, rng, audio)
		local = append(local, res)
		if !res.ok {
			// Do not hot-loop when the server is down or shedding.
			if !sleepCtx(ctx, retryBackoff) {
				break
			}
		}
	}
	col.add(local)
}

func runSession(parent context.Context, client asrpb.AsrServiceClient, cfg config, deadline time.Time, rng *rand.Rand, audio []byte) sessionResult {
	// Leave a little slack so the final message can land right at the deadline.
	timeout := time.Until(deadline) + 500*time.Millisecond
	if timeout < time.Second {
		timeout = time.Second
	}
	if cfg.streamTimeout > 0 && cfg.streamTimeout < timeout {
		timeout = cfg.streamTimeout
	}
	ctx, cancel := context.WithTimeout(parent, timeout)
	defer cancel()

	res := sessionResult{firstByte: -1}
	t0 := time.Now()
	stream, err := client.StreamTranscribe(ctx)
	if err != nil {
		res.e2e = time.Since(t0)
		res.code = status.Code(err).String()
		res.msg = err.Error()
		return res
	}

	var sent atomic.Int64
	sendErr := make(chan error, 1)
	go func() {
		for i := 0; i < cfg.chunks; i++ {
			if err := stream.Send(&asrpb.AudioChunk{
				Data:       audio,
				DurationMs: int32(cfg.chunkMs),
			}); err != nil {
				sendErr <- err
				return
			}
			sent.Add(1)
			if cfg.realtime {
				if !sleepCtx(ctx, time.Duration(cfg.chunkMs)*time.Millisecond) {
					sendErr <- ctx.Err()
					return
				}
			}
		}
		sendErr <- stream.CloseSend()
	}()

	var recvErr error
	final := false
	msgs := 0
	worker := ""
	var firstByte time.Duration = -1
	for {
		msg, err := stream.Recv()
		if err != nil {
			recvErr = err
			break
		}
		msgs++
		if firstByte < 0 {
			firstByte = time.Since(t0)
		}
		if worker == "" && msg.GetWorker() != "" {
			worker = msg.GetWorker()
		}
		if msg.GetFinal() {
			final = true
			break
		}
	}
	e2e := time.Since(t0)

	if final {
		// Server already finished; tear the stream down before draining the
		// sender so a blocked Send cannot hang the session.
		cancel()
		<-sendErr
		res.ok = true
		res.code = codes.OK.String()
		res.firstByte = firstByte
		res.e2e = e2e
		res.worker = worker
		res.chunks = sent.Load()
		res.msgs = msgs
		return res
	}

	cancel()
	<-sendErr

	res.firstByte = firstByte
	res.e2e = e2e
	res.chunks = sent.Load()
	res.msgs = msgs
	res.worker = worker
	switch {
	case errors.Is(recvErr, io.EOF):
		res.code = "EOF"
		res.msg = "server closed stream before a final transcript chunk"
	case recvErr != nil:
		res.code = status.Code(recvErr).String()
		res.msg = recvErr.Error()
	default:
		res.code = codes.Unknown.String()
		res.msg = "stream ended without a final transcript chunk"
	}
	if isCancelish(res.code) && (parent.Err() != nil || !time.Now().Before(deadline)) {
		res.cut = true
	}
	return res
}

func isCancelish(code string) bool {
	return code == codes.Canceled.String() || code == codes.DeadlineExceeded.String()
}

type stats struct {
	sessions            int
	ok, failed, aborted int
	errors              map[string]int
	chunksSent          int64
	transcripts         int
	firstBytes          []float64
	e2e                 []float64
	workers             map[string]int
	elapsed             time.Duration
	interrupted         bool
}

func summarize(all []sessionResult, elapsed time.Duration, interrupted bool) *stats {
	st := &stats{
		errors:      make(map[string]int),
		workers:     make(map[string]int),
		elapsed:     elapsed,
		interrupted: interrupted,
	}
	for _, r := range all {
		st.sessions++
		st.chunksSent += r.chunks
		st.transcripts += r.msgs
		if r.ok {
			st.ok++
			st.firstBytes = append(st.firstBytes, float64(r.firstByte.Microseconds())/1000)
			st.e2e = append(st.e2e, float64(r.e2e.Microseconds())/1000)
			w := r.worker
			if w == "" {
				w = "(unset)"
			}
			st.workers[w]++
			continue
		}
		if r.cut || (interrupted && isCancelish(r.code)) {
			st.aborted++
			continue
		}
		st.errors[r.code]++
		st.failed++
	}
	sort.Float64s(st.firstBytes)
	sort.Float64s(st.e2e)
	return st
}

func (st *stats) failureRate() float64 {
	denom := st.ok + st.failed
	if denom == 0 {
		return 0
	}
	return float64(st.failed) / float64(denom)
}

func latencies(vals []float64) latencyJSON {
	out := latencyJSON{Count: len(vals)}
	if len(vals) == 0 {
		return out
	}
	sum := 0.0
	for _, v := range vals {
		sum += v
	}
	out.Mean = round3(sum / float64(len(vals)))
	out.P50 = round3(percentile(vals, 50))
	out.P95 = round3(percentile(vals, 95))
	out.P99 = round3(percentile(vals, 99))
	return out
}

// percentile uses linear interpolation between closest ranks (numpy's default).
// vals must be sorted ascending.
func percentile(vals []float64, p float64) float64 {
	if len(vals) == 0 {
		return 0
	}
	if len(vals) == 1 {
		return vals[0]
	}
	pos := p / 100 * float64(len(vals)-1)
	lo := math.Floor(pos)
	hi := math.Ceil(pos)
	if lo == hi {
		return vals[int(lo)]
	}
	return vals[int(lo)] + (vals[int(hi)]-vals[int(lo)])*(pos-lo)
}

func printJSON(cfg config, st *stats) error {
	s := summaryJSON{
		Addr:           cfg.addr,
		Streams:        cfg.streams,
		ChunkMS:        cfg.chunkMs,
		Chunks:         cfg.chunks,
		Realtime:       cfg.realtime,
		DurationSec:    round3(cfg.duration.Seconds()),
		ElapsedSec:     round3(st.elapsed.Seconds()),
		Sessions:       st.sessions,
		OK:             st.ok,
		Failed:         st.failed,
		Aborted:        st.aborted,
		FailureRate:    round3(st.failureRate()),
		Errors:         map[string]int{},
		ChunksSent:     st.chunksSent,
		Transcripts:    st.transcripts,
		SessionsPerSec: round3(float64(st.sessions) / st.elapsed.Seconds()),
		FirstByteMS:    latencies(st.firstBytes),
		E2EMS:          latencies(st.e2e),
		Workers:        map[string]workerJSON{},
		Interrupted:    st.interrupted,
	}
	if st.elapsed <= 0 {
		s.SessionsPerSec = 0
	}
	for code, n := range st.errors {
		s.Errors[code] = n
	}
	for w, n := range st.workers {
		s.Workers[w] = workerJSON{Count: n, Share: round3(float64(n) / float64(st.ok))}
	}
	line, err := json.Marshal(s)
	if err != nil {
		return err
	}
	fmt.Println(string(line))
	return nil
}

func printReport(cfg config, st *stats) {
	fmt.Printf("target      %s (insecure=%t)\n", cfg.addr, cfg.insecure)
	fmt.Printf("offered     %d streams, %s, %d chunks x %dms per session (realtime=%t)\n",
		cfg.streams, cfg.duration, cfg.chunks, cfg.chunkMs, cfg.realtime)
	fmt.Printf("elapsed     %.2fs\n", st.elapsed.Seconds())
	fmt.Printf("sessions    %d total, ok %d (%.2f%%), failed %d (%.2f%%)",
		st.sessions, st.ok, pct(st.ok, st.ok+st.failed), st.failed, 100*st.failureRate())
	if st.aborted > 0 {
		fmt.Printf(", aborted %d (still open when the run ended)", st.aborted)
	}
	fmt.Printf("\n")
	fmt.Printf("traffic     %d chunks sent, %d transcript chunks received, %.2f sessions/s\n",
		st.chunksSent, st.transcripts, float64(st.sessions)/st.elapsed.Seconds())

	fb := latencies(st.firstBytes)
	if fb.Count == 0 {
		fmt.Printf("first-byte  no successful sessions\n")
	} else {
		fmt.Printf("first-byte  n=%d mean=%.2fms p50=%.2fms p95=%.2fms p99=%.2fms\n",
			fb.Count, fb.Mean, fb.P50, fb.P95, fb.P99)
	}
	e2e := latencies(st.e2e)
	if e2e.Count == 0 {
		fmt.Printf("e2e         no successful sessions\n")
	} else {
		fmt.Printf("e2e         n=%d mean=%.2fms p50=%.2fms p95=%.2fms p99=%.2fms\n",
			e2e.Count, e2e.Mean, e2e.P50, e2e.P95, e2e.P99)
	}

	printErrors(st)
	printWorkers(st)

	if st.interrupted {
		fmt.Printf("note        interrupted by signal; partial results\n")
	}
}

func printErrors(st *stats) {
	names := make([]string, 0, len(st.errors))
	for code := range st.errors {
		names = append(names, code)
	}
	if len(names) == 0 {
		fmt.Printf("errors      none\n")
		return
	}
	sort.Slice(names, func(i, j int) bool {
		if st.errors[names[i]] != st.errors[names[j]] {
			return st.errors[names[i]] > st.errors[names[j]]
		}
		return names[i] < names[j]
	})
	fmt.Printf("errors by class:\n")
	tw := tabwriter.NewWriter(os.Stdout, 0, 4, 2, ' ', 0)
	fmt.Fprintf(tw, "  CODE\tCOUNT\tSHARE\n")
	for _, code := range names {
		n := st.errors[code]
		fmt.Fprintf(tw, "  %s\t%d\t%.2f%%\n", code, n, pct(n, st.ok+st.failed))
	}
	tw.Flush()
}

func printWorkers(st *stats) {
	if len(st.workers) == 0 {
		fmt.Printf("workers     none\n")
		return
	}
	type row struct {
		name  string
		count int
	}
	rows := make([]row, 0, len(st.workers))
	for w, n := range st.workers {
		rows = append(rows, row{w, n})
	}
	sort.Slice(rows, func(i, j int) bool {
		if rows[i].count != rows[j].count {
			return rows[i].count > rows[j].count
		}
		return rows[i].name < rows[j].name
	})
	fmt.Printf("worker distribution (ok sessions):\n")
	tw := tabwriter.NewWriter(os.Stdout, 0, 4, 2, ' ', 0)
	fmt.Fprintf(tw, "  WORKER\tCOUNT\tSHARE\n")
	for _, r := range rows {
		fmt.Fprintf(tw, "  %s\t%d\t%.2f%%\n", r.name, r.count, pct(r.count, st.ok))
	}
	tw.Flush()
}

func dial(addr string, plaintext bool) (*grpc.ClientConn, error) {
	var creds credentials.TransportCredentials
	if plaintext {
		creds = insecure.NewCredentials()
	} else {
		host, _, err := net.SplitHostPort(addr)
		if err != nil {
			host = addr
		}
		creds = credentials.NewTLS(&tls.Config{MinVersion: tls.VersionTLS12, ServerName: host})
	}
	cc, err := grpc.NewClient(addr, grpc.WithTransportCredentials(creds))
	if err != nil {
		return nil, fmt.Errorf("dial %s: %w", addr, err)
	}
	cc.Connect()
	waitCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	for {
		state := cc.GetState()
		if state == connectivity.Ready {
			return cc, nil
		}
		if !cc.WaitForStateChange(waitCtx, state) {
			last := cc.GetState()
			_ = cc.Close()
			return nil, fmt.Errorf("dial %s: not ready after 5s (last state %s)", addr, last)
		}
	}
}

func sleepCtx(ctx context.Context, d time.Duration) bool {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-t.C:
		return true
	}
}

func pct(part, total int) float64 {
	if total == 0 {
		return 0
	}
	return 100 * float64(part) / float64(total)
}

func round3(v float64) float64 {
	return math.Round(v*1000) / 1000
}
