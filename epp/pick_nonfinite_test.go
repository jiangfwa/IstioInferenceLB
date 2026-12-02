package main

import (
	"math"
	"testing"
)

// A NaN metric (or any non-finite score) used to leave the tied set empty, so
// the round-robin index divided by zero and panicked the whole EPP. Every
// in-flight request then failed with "no healthy upstream" until the pod
// restarted. Pick must stay total: always a snapshot, or an error.
func TestPickNonFiniteScoreDoesNotPanic(t *testing.T) {
	reg := NewRegistry()
	reg.SetEndpoints([]Endpoint{{Addr: "10.0.0.1:50051", IP: "10.0.0.1", Port: 50051}})
	p := NewPicker(reg, DefaultWeights(), 48)

	reg.Update(Snapshot{
		Addr:        "10.0.0.1:50051",
		Healthy:     true,
		Scraped:     true,
		GPUMemRatio: math.NaN(),
		ModelLoaded: true,
	})

	for i := 0; i < 5; i++ {
		got, err := p.Pick(Subset{})
		if err != nil {
			t.Fatalf("pick %d: unexpected error: %v", i, err)
		}
		if got.Addr != "10.0.0.1:50051" {
			t.Fatalf("pick %d: got %q, want the only endpoint", i, got.Addr)
		}
	}
}

// Same totality guarantee when every candidate is unhealthy and scored at the
// maximum: the tied set must still contain all of them.
func TestPickAllUnhealthyScoresStillTies(t *testing.T) {
	reg := NewRegistry()
	reg.SetEndpoints([]Endpoint{
		{Addr: "10.0.0.1:50051", IP: "10.0.0.1", Port: 50051},
		{Addr: "10.0.0.2:50051", IP: "10.0.0.2", Port: 50051},
	})
	p := NewPicker(reg, DefaultWeights(), 48)

	seen := map[string]int{}
	for i := 0; i < 10; i++ {
		got, err := p.Pick(Subset{})
		if err != nil {
			t.Fatalf("pick %d: unexpected error: %v", i, err)
		}
		seen[got.Addr]++
	}
	if len(seen) != 2 {
		t.Fatalf("ties must rotate over every candidate, got %v", seen)
	}
}
