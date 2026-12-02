package main

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"

	corev3 "github.com/envoyproxy/go-control-plane/envoy/config/core/v3"
	extprocv3 "github.com/envoyproxy/go-control-plane/envoy/service/ext_proc/v3"
	typev3 "github.com/envoyproxy/go-control-plane/envoy/type/v3"
	"github.com/prometheus/client_golang/prometheus"
	dto "github.com/prometheus/client_model/go"
)

func TestPriorityLabel(t *testing.T) {
	cases := []struct {
		prio int
		want string
	}{
		{10, "high"},
		{100, "high"},
		{9, "normal"},
		{0, "normal"},
		{-9, "normal"},
		{-10, "low"},
		{-100, "low"},
	}
	for _, tc := range cases {
		if got := priorityLabel(tc.prio); got != tc.want {
			t.Errorf("priorityLabel(%d) = %q, want %q", tc.prio, got, tc.want)
		}
	}
}

func TestObjectiveNameIsCaseInsensitiveAndTrimmed(t *testing.T) {
	req := requestWithHeaders(&corev3.HeaderValue{
		Key:   "X-Gateway-Inference-Objective",
		Value: "  asr-realtime  ",
	})
	if got := objectiveName(req); got != "asr-realtime" {
		t.Fatalf("objectiveName = %q, want asr-realtime", got)
	}

	if got := objectiveName(requestWithHeaders()); got != "" {
		t.Fatalf("objectiveName without header = %q, want empty", got)
	}
	if got := objectiveName(requestWithHeaders(&corev3.HeaderValue{
		Key: "x-something-else", Value: "asr-realtime",
	})); got != "" {
		t.Fatalf("objectiveName with unrelated header = %q, want empty", got)
	}
}

func TestResolvePriorityUsesCache(t *testing.T) {
	cache := &ObjectiveCache{priorities: map[string]int{
		"asr-realtime": 10,
		"asr-batch":    -10,
		"asr-medium":   3,
	}}

	cases := []struct {
		name string
		req  *extprocv3.ProcessingRequest
		want int
	}{
		{"high hit", requestWithHeaders(&corev3.HeaderValue{Key: objectiveHeader, Value: "asr-realtime"}), 10},
		{"low hit", requestWithHeaders(&corev3.HeaderValue{Key: objectiveHeader, Value: "asr-batch"}), -10},
		{"normal hit", requestWithHeaders(&corev3.HeaderValue{Key: objectiveHeader, Value: "asr-medium"}), 3},
		{"cache miss", requestWithHeaders(&corev3.HeaderValue{Key: objectiveHeader, Value: "missing"}), 0},
		{"missing header", requestWithHeaders(), 0},
	}
	for _, tc := range cases {
		if got := resolvePriority(tc.req, cache); got != tc.want {
			t.Errorf("%s: resolvePriority = %d, want %d", tc.name, got, tc.want)
		}
	}
	if got := resolvePriority(requestWithHeaders(&corev3.HeaderValue{
		Key: objectiveHeader, Value: "asr-realtime",
	}), nil); got != 0 {
		t.Errorf("nil cache priority = %d, want 0", got)
	}
}

func TestObjectiveCacheRefreshAndRetention(t *testing.T) {
	tokenPath := filepath.Join(t.TempDir(), "token")
	if err := os.WriteFile(tokenPath, []byte("test-token\n"), 0o600); err != nil {
		t.Fatal(err)
	}

	var fail atomic.Bool
	mux := http.NewServeMux()
	mux.HandleFunc("/apis/inference.networking.x-k8s.io/v1alpha2/namespaces/asrlab/inferenceobjectives",
		func(w http.ResponseWriter, r *http.Request) {
			if got := r.Header.Get("Authorization"); got != "Bearer test-token" {
				t.Errorf("Authorization = %q", got)
			}
			if fail.Load() {
				http.Error(w, "boom", http.StatusInternalServerError)
				return
			}
			fmt.Fprint(w, `{
			  "items": [
			    {"metadata":{"name":"asr-realtime"},"spec":{"poolRef":{"name":"asr-pool"},"priority":10}},
			    {"metadata":{"name":"asr-batch"},"spec":{"poolRef":{"name":"asr-pool"},"priority":-10}},
			    {"metadata":{"name":"asr-unset"},"spec":{"poolRef":{"name":"asr-pool"}}}
			  ]
			}`)
		})
	srv := httptest.NewServer(mux)
	defer srv.Close()

	cache := NewObjectiveCache(DiscoveryConfig{
		APIBase:       srv.URL,
		TokenFile:     tokenPath,
		PoolNamespace: "asrlab",
	}, testLogger())

	n, err := cache.Refresh(context.Background())
	if err != nil {
		t.Fatalf("Refresh: %v", err)
	}
	if n != 3 {
		t.Fatalf("Refresh count = %d, want 3", n)
	}
	if got := cache.Priority("asr-realtime"); got != 10 {
		t.Errorf("asr-realtime priority = %d, want 10", got)
	}
	if got := cache.Priority("asr-batch"); got != -10 {
		t.Errorf("asr-batch priority = %d, want -10", got)
	}
	if got := cache.Priority("asr-unset"); got != 0 {
		t.Errorf("asr-unset priority = %d, want 0", got)
	}
	if got := cache.Priority("not-created-yet"); got != 0 {
		t.Errorf("unknown priority = %d, want 0", got)
	}

	// A failed refresh must retain the previous map; otherwise one API blip
	// silently demotes every realtime request to normal priority.
	fail.Store(true)
	if _, err := cache.Refresh(context.Background()); err == nil {
		t.Fatal("Refresh succeeded while API returned 500")
	}
	if got := cache.Priority("asr-realtime"); got != 10 {
		t.Errorf("priority after failed refresh = %d, want previous 10", got)
	}
	if got := cache.Len(); got != 3 {
		t.Errorf("cache len after failed refresh = %d, want 3", got)
	}
}

func TestPickWithPriorityHighBypassesSoftOverloadOnly(t *testing.T) {
	reg := registryWith(t, snap("10.0.0.1:50051", 49, 0, 0, 0, true, true))
	picker := NewPicker(reg, DefaultWeights(), 48)

	if _, err := picker.Pick(Subset{}); !errors.Is(err, ErrAllOverloaded) {
		t.Fatalf("normal Pick error = %v, want ErrAllOverloaded", err)
	}
	if _, err := picker.PickWithPriority(Subset{}, -10); !errors.Is(err, ErrAllOverloaded) {
		t.Fatalf("low-priority Pick error = %v, want ErrAllOverloaded", err)
	}
	got, err := picker.PickWithPriority(Subset{}, 10)
	if err != nil {
		t.Fatalf("high-priority Pick: %v", err)
	}
	if got.Addr != "10.0.0.1:50051" {
		t.Fatalf("high-priority pick = %q", got.Addr)
	}
}

func TestPickWithPriorityHighRespectsHardQueueCap(t *testing.T) {
	reg := registryWith(t,
		snap("10.0.0.1:50051", 95, 0, 0, 0, true, true),
		snap("10.0.0.2:50051", 96, 0, 0, 0, true, true),
	)
	picker := NewPicker(reg, DefaultWeights(), 48)

	got, err := picker.PickWithPriority(Subset{}, 10)
	if err != nil {
		t.Fatalf("high-priority Pick: %v", err)
	}
	if got.Addr != "10.0.0.1:50051" {
		t.Fatalf("picked %q, want the endpoint below the hard cap", got.Addr)
	}

	reg = registryWith(t,
		snap("10.0.0.1:50051", 96, 0, 0, 0, true, true),
		snap("10.0.0.2:50051", 120, 0, 0, 0, true, true),
	)
	picker = NewPicker(reg, DefaultWeights(), 48)
	if _, err := picker.PickWithPriority(Subset{}, 10); !errors.Is(err, ErrAllOverloaded) {
		t.Fatalf("high-priority Pick at hard cap error = %v, want ErrAllOverloaded", err)
	}

	// The hard cap is absolute; a failed scrape must not turn a known-high
	// queue into a loophole for high-priority traffic.
	reg = registryWith(t, snap("10.0.0.1:50051", 96, 0, 0, 0, false, false))
	picker = NewPicker(reg, DefaultWeights(), 48)
	if _, err := picker.PickWithPriority(Subset{}, 10); !errors.Is(err, ErrAllOverloaded) {
		t.Fatalf("high-priority Pick on unhealthy hard-capped endpoint error = %v, want ErrAllOverloaded", err)
	}
}

func TestProcessPriorityHeaderClasses(t *testing.T) {
	cases := []struct {
		name       string
		objective  string
		wantPick   bool
		wantStatus typev3.StatusCode
		wantLabel  string
	}{
		{"high cache hit bypasses soft overload", "asr-realtime", true, typev3.StatusCode_OK, "high"},
		{"low cache hit sheds", "asr-batch", false, typev3.StatusCode_TooManyRequests, "low"},
		{"cache miss is normal", "not-created-yet", false, typev3.StatusCode_TooManyRequests, "normal"},
		{"missing header is normal", "", false, typev3.StatusCode_TooManyRequests, "normal"},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			reg := registryWith(t,
				snap("10.0.0.1:50051", 49, 0, 0, 0, true, true),
				snap("10.0.0.2:50051", 50, 0, 0, 0, true, true),
			)
			picker := NewPicker(reg, DefaultWeights(), 48)
			metrics := NewMetrics()
			cache := &ObjectiveCache{priorities: map[string]int{
				"asr-realtime": 10,
				"asr-batch":    -10,
			}}
			server := NewExtProcServer(picker, metrics, testLogger()).WithObjectives(cache)

			req := &extprocv3.ProcessingRequest{
				Request: &extprocv3.ProcessingRequest_RequestHeaders{
					RequestHeaders: &extprocv3.HttpHeaders{Headers: &corev3.HeaderMap{}},
				},
			}
			if tc.objective != "" {
				req.GetRequestHeaders().Headers.Headers = append(req.GetRequestHeaders().Headers.Headers,
					&corev3.HeaderValue{Key: objectiveHeader, Value: tc.objective})
			}

			stream := &fakeStream{ctx: context.Background(), requests: []*extprocv3.ProcessingRequest{req}}
			if err := server.Process(stream); err != nil {
				t.Fatalf("Process: %v", err)
			}
			if len(stream.sent) != 1 {
				t.Fatalf("responses = %d, want 1", len(stream.sent))
			}
			resp := stream.sent[0]
			if tc.wantPick {
				hr := resp.GetRequestHeaders()
				if hr == nil {
					t.Fatalf("expected a picked endpoint, got %T", resp.GetResponse())
				}
				set := hr.GetResponse().GetHeaderMutation().GetSetHeaders()
				if len(set) != 1 || string(set[0].GetHeader().GetRawValue()) != "10.0.0.1:50051" {
					t.Fatalf("picked header = %+v, want 10.0.0.1:50051", set)
				}
			} else {
				im := resp.GetImmediateResponse()
				if im == nil {
					t.Fatalf("expected immediate response, got %T", resp.GetResponse())
				}
				if got := im.GetStatus().GetCode(); got != tc.wantStatus {
					t.Fatalf("status = %s, want %s", got, tc.wantStatus)
				}
			}
			if got := counterValue(t, metrics.PicksByPriority.WithLabelValues(tc.wantLabel)); got != 1 {
				t.Fatalf("picks_by_priority{%s} = %v, want 1", tc.wantLabel, got)
			}
		})
	}
}

func requestWithHeaders(headers ...*corev3.HeaderValue) *extprocv3.ProcessingRequest {
	return &extprocv3.ProcessingRequest{
		Request: &extprocv3.ProcessingRequest_RequestHeaders{
			RequestHeaders: &extprocv3.HttpHeaders{
				Headers: &corev3.HeaderMap{Headers: headers},
			},
		},
	}
}

func counterValue(t *testing.T, c prometheus.Counter) float64 {
	t.Helper()
	var m dto.Metric
	if err := c.Write(&m); err != nil {
		t.Fatalf("write counter: %v", err)
	}
	return m.GetCounter().GetValue()
}
