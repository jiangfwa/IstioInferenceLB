// Command grpc-unary-client is a fixed-rate load generator for the unary
// asr.v1.AsrService.Transcribe RPC. It sends at most -rps requests per second,
// records client-side latency for every call, and reports success/failure by
// gRPC code plus the worker that served each response.
package main

import (
	"context"
	"crypto/tls"
	"encoding/json"
	"flag"
	"fmt"
	"math"
	"math/rand/v2"
	"net"
	"os"
	"os/signal"
	"sort"
	"sync"
	"syscall"
	"text/tabwriter"
	"time"

	asrpb "asrlab/proto/gen"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/connectivity"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

// bytesPerMs is the fake payload size: 8 bytes of audio per millisecond.
// The proto only uses len(audio) as load, so the exact encoding does not matter.
const bytesPerMs = 8

type config struct {
	addr        string
	rps         float64
	concurrency int
	duration    time.Duration
	minMs       int
	maxMs       int
	model       string
	objective   string
	insecure    bool
	jsonOut     bool
}

type result struct {
	lat    time.Duration
	code   codes.Code
	worker string
	msg    string
}

type collector struct {
	mu  sync.Mutex
	all []result
}

func (c *collector) add(rs []result) {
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
	Addr              string                `json:"addr"`
	Model             string                `json:"model"`
	RPS               float64               `json:"rps"`
	Concurrency       int                   `json:"concurrency"`
	DurationSec       float64               `json:"duration_s"`
	ElapsedSec        float64               `json:"elapsed_s"`
	Sent              int                   `json:"sent"`
	Skipped           int                   `json:"skipped"`
	OK                int                   `json:"ok"`
	Failed            int                   `json:"failed"`
	Aborted           int                   `json:"aborted"`
	FailureRate       float64               `json:"failure_rate"`
	ResourceExhausted int                   `json:"resource_exhausted"`
	Errors            map[string]int        `json:"errors"`
	ThroughputRPS     float64               `json:"throughput_rps"`
	SuccessRPS        float64               `json:"success_rps"`
	LatencyMS         latencyJSON           `json:"latency_ms"`
	Workers           map[string]workerJSON `json:"workers"`
	Interrupted       bool                  `json:"interrupted"`
}

func main() {
	var cfg config
	flag.StringVar(&cfg.addr, "addr", "localhost:50051", "gRPC address of the ASR worker")
	flag.Float64Var(&cfg.rps, "rps", 20, "target requests per second (never exceeded)")
	flag.IntVar(&cfg.concurrency, "concurrency", 8, "number of in-flight request slots")
	flag.DurationVar(&cfg.duration, "duration", 60*time.Second, "load duration")
	flag.IntVar(&cfg.minMs, "min-ms", 500, "minimum synthetic audio duration in ms")
	flag.IntVar(&cfg.maxMs, "max-ms", 8000, "maximum synthetic audio duration in ms")
	flag.StringVar(&cfg.model, "model", "whisper-large-v3", "model name sent in each request")
	flag.StringVar(&cfg.objective, "objective", "", "InferenceObjective name sent as x-gateway-inference-objective (empty = none)")
	flag.BoolVar(&cfg.insecure, "insecure", true, "use plaintext gRPC (no TLS)")
	flag.BoolVar(&cfg.jsonOut, "json", false, "print exactly one JSON line instead of tables")
	flag.Parse()

	if err := run(cfg); err != nil {
		fmt.Fprintf(os.Stderr, "grpc-unary-client: %v\n", err)
		os.Exit(1)
	}
}

func validate(cfg config) error {
	switch {
	case cfg.addr == "":
		return fmt.Errorf("-addr must not be empty")
	case cfg.rps <= 0:
		return fmt.Errorf("-rps must be > 0")
	case cfg.concurrency < 1:
		return fmt.Errorf("-concurrency must be >= 1")
	case cfg.duration <= 0:
		return fmt.Errorf("-duration must be > 0")
	case cfg.minMs <= 0:
		return fmt.Errorf("-min-ms must be > 0")
	case cfg.maxMs < cfg.minMs:
		return fmt.Errorf("-max-ms must be >= -min-ms")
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
	interval := time.Duration(float64(time.Second) / cfg.rps)
	if interval <= 0 {
		interval = time.Nanosecond
	}

	jobs := make(chan struct{})
	col := &collector{}
	var wg sync.WaitGroup
	for i := 0; i < cfg.concurrency; i++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			runWorker(ctx, client, cfg, jobs, col, id)
		}(i)
	}

	started := time.Now()
	deadline := started.Add(cfg.duration)
	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	sent, skipped := 0, 0
dispatch:
	for {
		select {
		case <-ctx.Done():
			break dispatch
		case <-ticker.C:
			if !time.Now().Before(deadline) {
				break dispatch
			}
			select {
			case jobs <- struct{}{}:
				sent++
			default:
				// Every slot is busy: drop this tick instead of queueing,
				// so the offered rate never exceeds -rps.
				skipped++
			}
		}
	}
	elapsed := time.Since(started)

	close(jobs)
	wg.Wait()

	st := summarize(col.all, sent, skipped, elapsed, ctx.Err() != nil)
	if cfg.jsonOut {
		return printJSON(cfg, st)
	}
	printReport(cfg, st)
	return nil
}

func runWorker(ctx context.Context, client asrpb.AsrServiceClient, cfg config, jobs <-chan struct{}, col *collector, id int) {
	rng := rand.New(rand.NewPCG(uint64(id)+1, uint64(time.Now().UnixNano())))
	audio := make([]byte, cfg.maxMs*bytesPerMs)
	local := make([]result, 0, 64)

	for range jobs {
		durMs := cfg.minMs + rng.IntN(cfg.maxMs-cfg.minMs+1)
		req := &asrpb.TranscribeRequest{
			Model:      cfg.model,
			Audio:      audio[:durMs*bytesPerMs],
			DurationMs: int32(durMs),
		}
		reqCtx := ctx
		if cfg.objective != "" {
			reqCtx = metadata.AppendToOutgoingContext(ctx, "x-gateway-inference-objective", cfg.objective)
		}
		t0 := time.Now()
		resp, err := client.Transcribe(reqCtx, req)
		res := result{lat: time.Since(t0)}
		if err != nil {
			res.code = status.Code(err)
			res.msg = err.Error()
		} else {
			res.code = codes.OK
			res.worker = resp.GetWorker()
		}
		local = append(local, res)
	}
	col.add(local)
}

type stats struct {
	sent, skipped       int
	ok, failed, aborted int
	byCode              map[codes.Code]int
	latencies           []float64
	workers             map[string]int
	elapsed             time.Duration
	interrupted         bool
}

func summarize(all []result, sent, skipped int, elapsed time.Duration, interrupted bool) *stats {
	st := &stats{
		sent:        sent,
		skipped:     skipped,
		byCode:      make(map[codes.Code]int),
		workers:     make(map[string]int),
		elapsed:     elapsed,
		interrupted: interrupted,
	}
	for _, r := range all {
		if r.code == codes.OK {
			st.ok++
			st.latencies = append(st.latencies, float64(r.lat.Microseconds())/1000)
			w := r.worker
			if w == "" {
				w = "(unset)"
			}
			st.workers[w]++
			continue
		}
		st.byCode[r.code]++
		if interrupted && r.code == codes.Canceled {
			st.aborted++
			continue
		}
		st.failed++
	}
	sort.Float64s(st.latencies)
	return st
}

func (st *stats) failureRate() float64 {
	denom := st.ok + st.failed
	if denom == 0 {
		return 0
	}
	return float64(st.failed) / float64(denom)
}

func (st *stats) latency() latencyJSON {
	out := latencyJSON{Count: len(st.latencies)}
	if len(st.latencies) == 0 {
		return out
	}
	sum := 0.0
	for _, v := range st.latencies {
		sum += v
	}
	out.Mean = round3(sum / float64(len(st.latencies)))
	out.P50 = round3(percentile(st.latencies, 50))
	out.P95 = round3(percentile(st.latencies, 95))
	out.P99 = round3(percentile(st.latencies, 99))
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
		Addr:              cfg.addr,
		Model:             cfg.model,
		RPS:               cfg.rps,
		Concurrency:       cfg.concurrency,
		DurationSec:       round3(cfg.duration.Seconds()),
		ElapsedSec:        round3(st.elapsed.Seconds()),
		Sent:              st.sent,
		Skipped:           st.skipped,
		OK:                st.ok,
		Failed:            st.failed,
		Aborted:           st.aborted,
		FailureRate:       round3(st.failureRate()),
		ResourceExhausted: st.byCode[codes.ResourceExhausted],
		Errors:            map[string]int{},
		ThroughputRPS:     round3(float64(st.sent) / st.elapsed.Seconds()),
		SuccessRPS:        round3(float64(st.ok) / st.elapsed.Seconds()),
		LatencyMS:         st.latency(),
		Workers:           map[string]workerJSON{},
		Interrupted:       st.interrupted,
	}
	if st.elapsed <= 0 {
		s.ThroughputRPS = 0
		s.SuccessRPS = 0
	}
	for code, n := range st.byCode {
		if st.interrupted && code == codes.Canceled {
			continue
		}
		s.Errors[code.String()] = n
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
	fmt.Printf("target      %s (insecure=%t) model=%s\n", cfg.addr, cfg.insecure, cfg.model)
	fmt.Printf("offered     %.1f rps, concurrency %d, duration %s\n", cfg.rps, cfg.concurrency, cfg.duration)
	fmt.Printf("elapsed     %.2fs\n", st.elapsed.Seconds())
	fmt.Printf("sent        %d (skipped %d: slots busy)\n", st.sent, st.skipped)
	fmt.Printf("result      ok %d (%.2f%%), failed %d (%.2f%%)", st.ok, pct(st.ok, st.ok+st.failed), st.failed, 100*st.failureRate())
	if st.aborted > 0 {
		fmt.Printf(", aborted %d (canceled during shutdown)", st.aborted)
	}
	fmt.Printf("\n")
	fmt.Printf("throughput  %.2f req/s sent, %.2f req/s ok\n", float64(st.sent)/st.elapsed.Seconds(), float64(st.ok)/st.elapsed.Seconds())
	fmt.Printf("resource_exhausted %d\n", st.byCode[codes.ResourceExhausted])

	lat := st.latency()
	if lat.Count == 0 {
		fmt.Printf("latency     no successful requests\n")
	} else {
		fmt.Printf("latency(ok) n=%d mean=%.2fms p50=%.2fms p95=%.2fms p99=%.2fms\n",
			lat.Count, lat.Mean, lat.P50, lat.P95, lat.P99)
	}

	printErrors(st)
	printWorkers(st)

	if st.interrupted {
		fmt.Printf("note        interrupted by signal; partial results\n")
	}
}

func printErrors(st *stats) {
	codesList := make([]codes.Code, 0, len(st.byCode))
	for code := range st.byCode {
		if st.interrupted && code == codes.Canceled {
			continue
		}
		codesList = append(codesList, code)
	}
	if len(codesList) == 0 {
		fmt.Printf("errors      none\n")
		return
	}
	sort.Slice(codesList, func(i, j int) bool {
		if st.byCode[codesList[i]] != st.byCode[codesList[j]] {
			return st.byCode[codesList[i]] > st.byCode[codesList[j]]
		}
		return codesList[i].String() < codesList[j].String()
	})
	fmt.Printf("errors by gRPC code:\n")
	tw := tabwriter.NewWriter(os.Stdout, 0, 4, 2, ' ', 0)
	fmt.Fprintf(tw, "  CODE\tCOUNT\tSHARE\n")
	for _, code := range codesList {
		n := st.byCode[code]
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
	fmt.Printf("worker distribution (ok responses):\n")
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

func pct(part, total int) float64 {
	if total == 0 {
		return 0
	}
	return 100 * float64(part) / float64(total)
}

func round3(v float64) float64 {
	return math.Round(v*1000) / 1000
}
