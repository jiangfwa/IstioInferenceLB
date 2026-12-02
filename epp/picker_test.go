package main

import (
	"errors"
	"math"
	"testing"
)

func snap(addr string, queue, activeReq, activeStreams, gpu float64, loaded, healthy bool) Snapshot {
	return Snapshot{
		Addr:           addr,
		IP:             addr[:len(addr)-len(":50051")],
		Port:           50051,
		QueueDepth:     queue,
		ActiveRequests: activeReq,
		ActiveStreams:  activeStreams,
		GPUMemRatio:    gpu,
		ModelLoaded:    loaded,
		Healthy:        healthy,
	}
}

func registryWith(t *testing.T, snaps ...Snapshot) *Registry {
	t.Helper()
	reg := NewRegistry()
	eps := make([]Endpoint, 0, len(snaps))
	for _, s := range snaps {
		eps = append(eps, Endpoint{Addr: s.Addr, IP: s.IP, Port: s.Port})
	}
	if n := reg.SetEndpoints(eps); n != len(snaps) {
		t.Fatalf("SetEndpoints = %d, want %d", n, len(snaps))
	}
	for _, s := range snaps {
		if !reg.Update(s) {
			t.Fatalf("Update(%s) = false", s.Addr)
		}
	}
	return reg
}

func TestScoreFormula(t *testing.T) {
	p := NewPicker(NewRegistry(), DefaultWeights(), 48)
	got := p.Score(snap("10.0.0.1:50051", 32, 4, 4, 0.5, true, true))
	want := 2.0*(32.0/64.0) + 2.0*((4.0+4.0)/16.0) + 1.0*0.5 + 10.0*(1-1)
	if math.Abs(got-want) > 1e-12 {
		t.Fatalf("Score = %v, want %v", got, want)
	}
	if got != 2.5 {
		t.Fatalf("Score = %v, want 2.5", got)
	}
}

func TestScoreModelNotLoadedPenalty(t *testing.T) {
	p := NewPicker(NewRegistry(), DefaultWeights(), 48)
	loaded := p.Score(snap("10.0.0.1:50051", 0, 0, 0, 0, true, true))
	notLoaded := p.Score(snap("10.0.0.1:50051", 0, 0, 0, 0, false, true))
	if notLoaded-loaded != 10 {
		t.Fatalf("model penalty = %v, want 10", notLoaded-loaded)
	}
}

func TestScoreUnhealthyIsWorst(t *testing.T) {
	p := NewPicker(NewRegistry(), DefaultWeights(), 48)
	healthy := p.Score(snap("10.0.0.1:50051", 64, 16, 16, 1, true, true))
	unhealthy := p.Score(snap("10.0.0.2:50051", 0, 0, 0, 0, true, false))
	if unhealthy != UnhealthyScore {
		t.Fatalf("unhealthy score = %v, want %v", unhealthy, UnhealthyScore)
	}
	if unhealthy <= healthy {
		t.Fatalf("unhealthy score %v must exceed worst healthy score %v", unhealthy, healthy)
	}
}

func TestPickLowestScore(t *testing.T) {
	busy := snap("10.0.0.1:50051", 40, 8, 8, 0.9, true, true)
	idle := snap("10.0.0.2:50051", 2, 1, 0, 0.1, true, true)
	p := NewPicker(registryWith(t, busy, idle), DefaultWeights(), 48)

	got, err := p.Pick(Subset{})
	if err != nil {
		t.Fatalf("Pick: %v", err)
	}
	if got.Addr != idle.Addr {
		t.Fatalf("Pick = %s, want %s", got.Addr, idle.Addr)
	}
	if p.Inflight(idle.Addr) != 1 {
		t.Fatalf("inflight = %d, want 1", p.Inflight(idle.Addr))
	}
	p.Release(idle.Addr)
	if p.Inflight(idle.Addr) != 0 {
		t.Fatalf("inflight after release = %d, want 0", p.Inflight(idle.Addr))
	}
}

func TestPickTieRoundRobins(t *testing.T) {
	// Identical metrics => identical scores. A tied fleet must be used evenly,
	// otherwise every request lands on the single lowest-address pod.
	a := snap("10.0.0.2:50051", 7, 3, 1, 0.4, true, true)
	b := snap("10.0.0.10:50051", 7, 3, 1, 0.4, true, true)
	p := NewPicker(registryWith(t, a, b), DefaultWeights(), 48)

	counts := map[string]int{}
	for i := 0; i < 10; i++ {
		got, err := p.Pick(Subset{})
		if err != nil {
			t.Fatalf("Pick %d: %v", i, err)
		}
		counts[got.Addr]++
		p.Release(got.Addr)
	}
	if counts[a.Addr] != 5 || counts[b.Addr] != 5 {
		t.Fatalf("tie not round-robined: %v", counts)
	}

	// First pick is deterministic: the tied set is iterated in address order,
	// and "10.0.0.10" sorts before "10.0.0.2".
	p2 := NewPicker(registryWith(t, a, b), DefaultWeights(), 48)
	first, err := p2.Pick(Subset{})
	if err != nil {
		t.Fatalf("Pick: %v", err)
	}
	if first.Addr != "10.0.0.10:50051" {
		t.Fatalf("first pick = %s, want 10.0.0.10:50051", first.Addr)
	}
}

func TestPickSubsetHasPriority(t *testing.T) {
	best := snap("10.0.0.1:50051", 0, 0, 0, 0, true, true)
	subsetOnly := snap("10.0.0.2:50051", 40, 10, 6, 0.8, false, true)
	p := NewPicker(registryWith(t, best, subsetOnly), DefaultWeights(), 48)

	got, err := p.Pick(Subset{Present: true, Addrs: []string{subsetOnly.Addr}})
	if err != nil {
		t.Fatalf("Pick: %v", err)
	}
	if got.Addr != subsetOnly.Addr {
		t.Fatalf("Pick = %s, want subset endpoint %s", got.Addr, subsetOnly.Addr)
	}
}

func TestPickSubsetUnknownEndpointStillRoutable(t *testing.T) {
	known := snap("10.0.0.1:50051", 0, 0, 0, 0, true, true)
	p := NewPicker(registryWith(t, known), DefaultWeights(), 48)

	// Subset is authoritative and may be ahead of the 5s discovery refresh.
	got, err := p.Pick(Subset{Present: true, Addrs: []string{"10.0.0.9:50051"}})
	if err != nil {
		t.Fatalf("Pick: %v", err)
	}
	if got.Addr != "10.0.0.9:50051" {
		t.Fatalf("Pick = %s, want 10.0.0.9:50051", got.Addr)
	}
}

func TestPickSubsetEmptyReturns503(t *testing.T) {
	p := NewPicker(registryWith(t, snap("10.0.0.1:50051", 0, 0, 0, 0, true, true)), DefaultWeights(), 48)

	_, err := p.Pick(Subset{Present: true, Addrs: nil})
	if !errors.Is(err, ErrNoEndpoints) {
		t.Fatalf("Pick err = %v, want ErrNoEndpoints", err)
	}
	if code := StatusCodeForError(err); code != 503 {
		t.Fatalf("status = %d, want 503", code)
	}
	// The full pool must NOT be used as a fallback for an empty subset.
	if p.Inflight("10.0.0.1:50051") != 0 {
		t.Fatal("pick incremented inflight on failure")
	}
}

func TestPickNoEndpointsReturns503(t *testing.T) {
	p := NewPicker(NewRegistry(), DefaultWeights(), 48)
	_, err := p.Pick(Subset{})
	if !errors.Is(err, ErrNoEndpoints) {
		t.Fatalf("Pick err = %v, want ErrNoEndpoints", err)
	}
	if code := StatusCodeForError(err); code != 503 {
		t.Fatalf("status = %d, want 503", code)
	}
}

func TestPickAllOverloadedReturns429(t *testing.T) {
	a := snap("10.0.0.1:50051", 49, 0, 0, 0.1, true, true)
	b := snap("10.0.0.2:50051", 120, 30, 10, 0.9, true, true)
	p := NewPicker(registryWith(t, a, b), DefaultWeights(), 48)

	_, err := p.Pick(Subset{})
	if !errors.Is(err, ErrAllOverloaded) {
		t.Fatalf("Pick err = %v, want ErrAllOverloaded", err)
	}
	if code := StatusCodeForError(err); code != 429 {
		t.Fatalf("status = %d, want 429", code)
	}
}

func TestPickOneNonOverloadedWins(t *testing.T) {
	overloaded := snap("10.0.0.1:50051", 100, 0, 0, 0.1, true, true)
	atLimit := snap("10.0.0.2:50051", 48, 0, 0, 0.9, true, true)
	p := NewPicker(registryWith(t, overloaded, atLimit), DefaultWeights(), 48)

	// The overloaded endpoint has the better score only if its other terms are
	// low; here queue dominates, so the at-limit endpoint is chosen and the
	// request is not shed.
	got, err := p.Pick(Subset{})
	if err != nil {
		t.Fatalf("Pick: %v", err)
	}
	if got.Addr != atLimit.Addr {
		t.Fatalf("Pick = %s, want %s", got.Addr, atLimit.Addr)
	}
}

func TestPickOverloadUsesStrictThreshold(t *testing.T) {
	atLimit := snap("10.0.0.1:50051", 48, 0, 0, 0, true, true)
	p := NewPicker(registryWith(t, atLimit), DefaultWeights(), 48)
	if p.IsOverloaded(atLimit) {
		t.Fatal("queue == overload threshold must not be overloaded")
	}
	if _, err := p.Pick(Subset{}); err != nil {
		t.Fatalf("Pick: %v", err)
	}

	above := snap("10.0.0.2:50051", 49, 0, 0, 0, true, true)
	p = NewPicker(registryWith(t, above), DefaultWeights(), 48)
	if !p.IsOverloaded(above) {
		t.Fatal("queue > overload threshold must be overloaded")
	}
	if _, err := p.Pick(Subset{}); !errors.Is(err, ErrAllOverloaded) {
		t.Fatalf("Pick err = %v, want ErrAllOverloaded", err)
	}
}

func TestUnhealthyNeverPreferred(t *testing.T) {
	unhealthy := snap("10.0.0.1:50051", 0, 0, 0, 0, true, false)
	healthy := snap("10.0.0.2:50051", 48, 16, 16, 1, false, true)
	p := NewPicker(registryWith(t, unhealthy, healthy), DefaultWeights(), 48)

	got, err := p.Pick(Subset{})
	if err != nil {
		t.Fatalf("Pick: %v", err)
	}
	if got.Addr != healthy.Addr {
		t.Fatalf("Pick = %s, want healthy %s", got.Addr, healthy.Addr)
	}
}

func TestSubsetAddressNormalization(t *testing.T) {
	cases := []struct {
		in   string
		want string
		ok   bool
	}{
		{"10.0.0.1:50051", "10.0.0.1:50051", true},
		{"[fd00::1]:50051", "[fd00::1]:50051", true},
		{"10.0.0.1", "", false},
		{" 10.0.0.1:50051 ", "10.0.0.1:50051", true},
		{"worker-0:50051", "", false},
		{"10.0.0.1:notaport", "", false},
		{"", "", false},
	}
	for _, tc := range cases {
		got, ok := normalizeSubsetAddr(tc.in)
		if ok != tc.ok || got != tc.want {
			t.Fatalf("normalizeSubsetAddr(%q) = (%q,%v), want (%q,%v)", tc.in, got, ok, tc.want, tc.ok)
		}
	}
}

func TestRegistrySetEndpointsPreservesSnapshots(t *testing.T) {
	reg := registryWith(t, snap("10.0.0.1:50051", 10, 2, 1, 0.3, true, true))
	reg.SetEndpoints([]Endpoint{{Addr: "10.0.0.1:50051"}})
	got, ok := reg.Get("10.0.0.1:50051")
	if !ok {
		t.Fatal("endpoint missing after refresh")
	}
	if got.QueueDepth != 10 || !got.Healthy {
		t.Fatalf("snapshot not preserved: %+v", got)
	}
}
