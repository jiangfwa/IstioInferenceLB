package main

import (
	"math"
	"strings"

	extprocv3 "github.com/envoyproxy/go-control-plane/envoy/service/ext_proc/v3"
)

const (
	// objectiveHeader is set by the client (gRPC metadata becomes an Envoy
	// request header). HTTP/2 requires lower-case names on the wire, but the
	// lookup below is case-insensitive because test clients and proxies differ.
	objectiveHeader = "x-gateway-inference-objective"

	// A priority of +10 or more is "high"; -10 or less is "low". Values in
	// between keep the pre-T13 behavior.
	highPriorityThreshold = 10
	lowPriorityThreshold  = -10

	// T13 has no second queue flag, so the hard cap is derived from the
	// existing soft threshold. High-priority traffic may jump the soft limit
	// but not an unbounded backlog; 2x is deliberately conservative and is
	// documented in README.
	hardQueueMultiplier = 2.0
)

// priorityLabel maps an integer priority to the bounded label set used by
// epp_picks_by_priority_total.
func priorityLabel(prio int) string {
	switch {
	case prio >= highPriorityThreshold:
		return "high"
	case prio <= lowPriorityThreshold:
		return "low"
	default:
		return "normal"
	}
}

func isHighPriority(prio int) bool { return prio >= highPriorityThreshold }

// objectiveName reads x-gateway-inference-objective from the request headers.
// Header keys are compared case-insensitively; a missing or empty header means
// no objective, which resolves to priority 0.
func objectiveName(req *extprocv3.ProcessingRequest) string {
	h := req.GetRequestHeaders()
	if h == nil {
		return ""
	}
	for _, hv := range h.GetHeaders().GetHeaders() {
		if strings.EqualFold(hv.GetKey(), objectiveHeader) {
			return strings.TrimSpace(headerValue(hv))
		}
	}
	return ""
}

// resolvePriority maps the client's objective name through the cache. A cache
// miss is normal priority: objectives are optional and may be created after
// the first request.
func resolvePriority(req *extprocv3.ProcessingRequest, cache *ObjectiveCache) int {
	name := objectiveName(req)
	if name == "" || cache == nil {
		return 0
	}
	return cache.Priority(name)
}

// hardQueueLimit is the absolute queue depth at or above which even
// high-priority traffic must not be sent to an endpoint.
func (p *Picker) hardQueueLimit() float64 {
	return p.overloadQueue * hardQueueMultiplier
}

func (p *Picker) withinHardQueueLimit(s Snapshot) bool {
	// The hard cap is absolute: it applies even to an endpoint whose last
	// scrape failed. A stale queue gauge above the cap is still evidence that
	// sending more work there would make the backlog worse.
	return s.QueueDepth < p.hardQueueLimit()
}

// PickWithPriority is the T13-aware form of Pick. Normal priority is exactly
// the old behavior. High priority may use endpoints above the soft overload
// threshold, but only within hardQueueLimit. Low priority is returned as 429
// when every candidate is overloaded (the gateway queues it instead of
// letting it consume the last slot).
func (p *Picker) PickWithPriority(subset Subset, prio int) (Snapshot, error) {
	candidates, err := p.priorityCandidates(subset)
	if err != nil {
		return Snapshot{}, err
	}

	if isHighPriority(prio) {
		// Drop endpoints at or beyond the hard cap. A high-priority request
		// bypasses the soft threshold, not capacity itself.
		eligible := make([]Snapshot, 0, len(candidates))
		for _, c := range candidates {
			if !p.withinHardQueueLimit(c) {
				continue
			}
			eligible = append(eligible, c)
		}
		candidates = eligible
		if len(candidates) == 0 {
			return Snapshot{}, ErrAllOverloaded
		}
	}

	allOverloaded := true
	for _, c := range candidates {
		if !p.IsOverloaded(c) {
			allOverloaded = false
			break
		}
	}
	// High priority deliberately ignores the soft limit; everyone else keeps
	// the old 429 behavior when no candidate has capacity.
	if allOverloaded && !isHighPriority(prio) {
		return Snapshot{}, ErrAllOverloaded
	}

	return p.chooseCandidate(candidates)
}

// priorityCandidates mirrors Pick's subset-vs-discovery candidate collection.
// Pick is a thin priority-0 wrapper, so both paths use this code.
func (p *Picker) priorityCandidates(subset Subset) ([]Snapshot, error) {
	candidates := make([]Snapshot, 0, 8)
	if subset.Present {
		seen := make(map[string]struct{}, len(subset.Addrs))
		for _, raw := range subset.Addrs {
			addr, ok := normalizeSubsetAddr(raw)
			if !ok {
				continue
			}
			if _, dup := seen[addr]; dup {
				continue
			}
			seen[addr] = struct{}{}
			if snap, found := p.registry.Get(addr); found {
				candidates = append(candidates, snap)
				continue
			}
			// Subset entries may race ahead of the 5s discovery refresh.
			// Score them as unhealthy instead of dropping them silently.
			candidates = append(candidates, Snapshot{Addr: addr})
		}
		if len(candidates) == 0 {
			return nil, ErrNoEndpoints
		}
		return candidates, nil
	}

	candidates = p.registry.List()
	if len(candidates) == 0 {
		return nil, ErrNoEndpoints
	}
	return candidates, nil
}

// chooseCandidate applies the existing effective score and round-robin tie
// break, then accounts for the pick in the inflight map.
func (p *Picker) chooseCandidate(candidates []Snapshot) (Snapshot, error) {
	bestScore := math.Inf(1)
	tied := make([]Snapshot, 0, len(candidates))
	for _, c := range candidates {
		score := p.effectiveScore(c)
		switch {
		case math.IsNaN(score) || math.IsInf(score, 1):
			score = UnhealthyScore
		case math.IsInf(score, -1):
			score = -UnhealthyScore
		}
		switch {
		case len(tied) == 0 || score < bestScore-tieEpsilon:
			bestScore = score
			tied = append(tied[:0], c)
		case math.Abs(score-bestScore) <= tieEpsilon:
			tied = append(tied, c)
		}
	}
	if len(tied) == 0 {
		// candidates is non-empty and the loop seeds tied, but never let a
		// pick turn into a modulo-by-zero panic.
		return Snapshot{}, ErrNoEndpoints
	}
	sortSnapshots(tied)
	best := tied[int(p.rr.Add(1)-1)%len(tied)]

	p.mu.Lock()
	p.inflight[best.Addr]++
	p.mu.Unlock()
	return best, nil
}
