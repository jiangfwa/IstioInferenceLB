package main

import (
	"errors"
	"math"
	"net"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

// Scoring constants come from CONTRACTS.md. They are deliberately not
// configurable: only the weights are tunable via flags / env.
const (
	queueNormalizer  = 64.0
	activeNormalizer = 16.0
	// tieEpsilon groups candidates whose scores are indistinguishable in
	// floating point, so an idle fleet ties and round-robins instead of
	// hammering one pod.
	tieEpsilon = 1e-9

	// UnhealthyScore is used for endpoints whose metrics scrape failed. It is
	// "effectively infinite": any endpoint with a real score wins, and among
	// unhealthy endpoints the lexicographic tie-break still applies.
	UnhealthyScore = 1e9
)

var (
	// ErrNoEndpoints means there is nothing to route to. The ext_proc handler
	// maps this to HTTP 503.
	ErrNoEndpoints = errors.New("epp: no candidate endpoints")
	// ErrAllOverloaded means every candidate's queue depth is above
	// --overload-queue. The ext_proc handler maps this to HTTP 429.
	ErrAllOverloaded = errors.New("epp: all candidate endpoints are overloaded")
)

// Weights are the tunable parts of the scoring formula.
type Weights struct {
	Queue  float64
	Active float64
	GPU    float64
	Model  float64
}

// DefaultWeights matches the defaults in CONTRACTS.md.
func DefaultWeights() Weights {
	return Weights{Queue: 2, Active: 2, GPU: 1, Model: 10}
}

// Endpoint is one routable worker (podIP:targetPort).
type Endpoint struct {
	Addr string
	IP   string
	Port int
}

// Snapshot is the last known state of one endpoint. Healthy is only set by a
// successful scrape; everything else is copied from discovery.
type Snapshot struct {
	Addr           string
	IP             string
	Port           int
	QueueDepth     float64
	ActiveRequests float64
	ActiveStreams  float64
	GPUMemRatio    float64
	ModelLoaded    bool
	Healthy        bool
	Scraped        bool
	ScrapedAt      time.Time
	LastError      string
}

type endpointState struct {
	snap Snapshot
}

// Registry is the shared endpoint table: discovery replaces the address set,
// the scraper updates per-endpoint snapshots, and the picker reads snapshots.
type Registry struct {
	mu  sync.RWMutex
	eps map[string]*endpointState
}

func NewRegistry() *Registry {
	return &Registry{eps: make(map[string]*endpointState)}
}

// SetEndpoints replaces the discovered endpoint set while preserving the last
// scrape snapshot of endpoints that survived the update.
func (r *Registry) SetEndpoints(eps []Endpoint) int {
	next := make(map[string]*endpointState, len(eps))
	for _, ep := range eps {
		ep, ok := normalizeEndpoint(ep)
		if !ok {
			continue
		}
		r.mu.RLock()
		old := r.eps[ep.Addr]
		r.mu.RUnlock()
		if old != nil {
			next[ep.Addr] = old
			continue
		}
		next[ep.Addr] = &endpointState{snap: Snapshot{
			Addr: ep.Addr,
			IP:   ep.IP,
			Port: ep.Port,
		}}
	}
	r.mu.Lock()
	r.eps = next
	r.mu.Unlock()
	return len(next)
}

// List returns a stable, address-sorted copy of all snapshots.
func (r *Registry) List() []Snapshot {
	r.mu.RLock()
	out := make([]Snapshot, 0, len(r.eps))
	for _, st := range r.eps {
		out = append(out, st.snap)
	}
	r.mu.RUnlock()
	sortSnapshots(out)
	return out
}

// Get returns a copy of one endpoint snapshot.
func (r *Registry) Get(addr string) (Snapshot, bool) {
	r.mu.RLock()
	st, ok := r.eps[addr]
	r.mu.RUnlock()
	if !ok {
		return Snapshot{}, false
	}
	return st.snap, true
}

// Update stores a successful scrape result. It only updates endpoints that are
// still part of the discovered set.
func (r *Registry) Update(s Snapshot) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	st, ok := r.eps[s.Addr]
	if !ok {
		return false
	}
	st.snap = s
	return true
}

// MarkFailure marks an endpoint as unhealthy after a failed scrape. It keeps
// the last observed values for observability, but Score() ignores them.
// It returns whether the endpoint existed and whether it was healthy before.
func (r *Registry) MarkFailure(addr string, err error, now time.Time) (found, wasHealthy bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	st, ok := r.eps[addr]
	if !ok {
		return false, false
	}
	wasHealthy = st.snap.Healthy
	st.snap.Healthy = false
	st.snap.ScrapedAt = now
	if err != nil {
		st.snap.LastError = err.Error()
	}
	return true, wasHealthy
}

func (r *Registry) Len() int {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return len(r.eps)
}

func (r *Registry) HealthyCount() int {
	r.mu.RLock()
	defer r.mu.RUnlock()
	n := 0
	for _, st := range r.eps {
		if st.snap.Healthy {
			n++
		}
	}
	return n
}

func normalizeEndpoint(ep Endpoint) (Endpoint, bool) {
	if ep.Port == 0 || ep.IP == "" {
		host, port, err := net.SplitHostPort(ep.Addr)
		if err == nil {
			if ep.IP == "" {
				ep.IP = host
			}
			if ep.Port == 0 {
				if p, convErr := strconv.Atoi(port); convErr == nil {
					ep.Port = p
				}
			}
		}
	}
	if ep.IP == "" || ep.Port <= 0 || ep.Port > 65535 {
		return Endpoint{}, false
	}
	ep.Addr = net.JoinHostPort(ep.IP, strconv.Itoa(ep.Port))
	return ep, true
}

// Subset carries the optional candidate list from the gateway. Present is
// distinct from "empty": the GIE protocol requires 503 when the key is set but
// the list is empty, while an absent key means "use discovery".
type Subset struct {
	Present bool
	Addrs   []string
}

// Picker chooses one endpoint per request. inflight is bookkeeping for the
// response-headers decrement; scoring itself only uses scraped metrics so it
// stays exactly equal to the contract formula.
type Picker struct {
	registry      *Registry
	weights       Weights
	overloadQueue float64

	mu       sync.Mutex
	inflight map[string]int

	// rr rotates among equally-scoring candidates so a fleet of idle workers
	// still receives an even share instead of one pod winning every tie.
	rr atomic.Uint64
}

func NewPicker(reg *Registry, weights Weights, overloadQueue int) *Picker {
	return &Picker{
		registry:      reg,
		weights:       weights,
		overloadQueue: float64(overloadQueue),
		inflight:      make(map[string]int),
	}
}

func (p *Picker) Weights() Weights { return p.weights }

// Score implements:
//
//	score = wQueue*(queue/64) + wActive*(active_requests+active_streams)/16
//	      + wGPU*gpu_mem_ratio + wModel*(1-model_loaded)
//
// A failed scrape yields UnhealthyScore so the endpoint is picked only when
// nothing healthier exists.
func (p *Picker) Score(s Snapshot) float64 {
	return p.scoreWithActive(s, float64(s.ActiveRequests+s.ActiveStreams))
}

// scoreWithActive is Score with an explicit in-flight count. A scrape is only
// 1s fresh, so a slow endpoint can look idle between refreshes; the picker's
// own counter is always current and must not be ignored.
func (p *Picker) scoreWithActive(s Snapshot, active float64) float64 {
	if !s.Healthy {
		return UnhealthyScore
	}
	modelLoaded := 0.0
	if s.ModelLoaded {
		modelLoaded = 1.0
	}
	score := p.weights.Queue*(s.QueueDepth/queueNormalizer) +
		p.weights.Active*(active/activeNormalizer) +
		p.weights.GPU*s.GPUMemRatio +
		p.weights.Model*(1-modelLoaded)
	if math.IsNaN(score) || math.IsInf(score, 0) {
		return UnhealthyScore
	}
	return score
}

// effectiveScore never scores an endpoint as less loaded than the requests the
// picker has already routed to it and not yet seen answered.
func (p *Picker) effectiveScore(s Snapshot) float64 {
	active := float64(s.ActiveRequests + s.ActiveStreams)
	if inf := float64(p.Inflight(s.Addr)); s.Healthy && inf > active {
		active = inf
	}
	return p.scoreWithActive(s, active)
}

// IsOverloaded reports whether the endpoint's queue is above the configured
// threshold ("超阈值" => strictly greater). Endpoints without a healthy scrape
// are not classified as overloaded: they are already the worst by score, and
// treating an unreachable metrics endpoint as overload would convert a
// monitoring outage into a 429 storm.
func (p *Picker) IsOverloaded(s Snapshot) bool {
	return s.Healthy && s.QueueDepth > p.overloadQueue
}

// Pick is the priority-unaware entry point kept for existing callers and
// tests. Normal priority is exactly the pre-T13 behavior.
func (p *Picker) Pick(subset Subset) (Snapshot, error) {
	return p.PickWithPriority(subset, 0)
}

// Release decrements the per-endpoint in-flight counter. It is called when the
// response-headers phase arrives (or when the ext_proc stream ends early).
func (p *Picker) Release(addr string) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if n := p.inflight[addr]; n <= 1 {
		delete(p.inflight, addr)
	} else {
		p.inflight[addr] = n - 1
	}
}

func (p *Picker) Inflight(addr string) int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.inflight[addr]
}

// StatusCodeForError maps picker errors to the HTTP status required by the
// gateway contract.
func StatusCodeForError(err error) int {
	switch {
	case errors.Is(err, ErrNoEndpoints):
		return 503
	case errors.Is(err, ErrAllOverloaded):
		return 429
	default:
		return 500
	}
}

func normalizeSubsetAddr(raw string) (string, bool) {
	s := strings.TrimSpace(strings.Trim(raw, `"`))
	if s == "" {
		return "", false
	}
	host, port, err := net.SplitHostPort(s)
	if err == nil {
		ip := net.ParseIP(host)
		p, convErr := strconv.Atoi(port)
		if ip == nil || convErr != nil || p <= 0 || p > 65535 {
			return "", false
		}
		return net.JoinHostPort(host, port), true
	}
	// The protocol sends ip:port. A bare IP is rejected rather than guessed:
	// 8080 is the metrics port, while routing goes to the pool's targetPort.
	return "", false
}

func sortSnapshots(s []Snapshot) {
	for i := 1; i < len(s); i++ {
		for j := i; j > 0 && s[j].Addr < s[j-1].Addr; j-- {
			s[j], s[j-1] = s[j-1], s[j]
		}
	}
}
