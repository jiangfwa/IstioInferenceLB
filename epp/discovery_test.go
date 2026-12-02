package main

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"
)

func TestDiscoveryRefresh(t *testing.T) {
	tokenPath := filepath.Join(t.TempDir(), "token")
	if err := os.WriteFile(tokenPath, []byte("test-token\n"), 0o600); err != nil {
		t.Fatal(err)
	}

	mux := http.NewServeMux()
	mux.HandleFunc("/apis/inference.networking.k8s.io/v1/namespaces/asrlab/inferencepools/asr-pool",
		func(w http.ResponseWriter, r *http.Request) {
			if got := r.Header.Get("Authorization"); got != "Bearer test-token" {
				t.Errorf("Authorization = %q", got)
			}
			fmt.Fprint(w, `{
			  "spec": {
			    "selector": {"matchLabels": {"app": "asr-worker"}},
			    "targetPorts": [{"number": 50051}]
			  }
			}`)
		})
	mux.HandleFunc("/api/v1/namespaces/asrlab/pods", func(w http.ResponseWriter, r *http.Request) {
		if got := r.URL.Query().Get("labelSelector"); got != "app=asr-worker" {
			t.Errorf("labelSelector = %q", got)
		}
		fmt.Fprint(w, `{
		  "items": [
		    {"metadata":{"name":"ready"},"status":{"phase":"Running","podIP":"10.0.0.2",
		      "conditions":[{"type":"Ready","status":"True"}]}},
		    {"metadata":{"name":"not-ready"},"status":{"phase":"Running","podIP":"10.0.0.3",
		      "conditions":[{"type":"Ready","status":"False"}]}},
		    {"metadata":{"name":"pending"},"status":{"phase":"Pending","podIP":"10.0.0.4",
		      "conditions":[{"type":"Ready","status":"True"}]}},
		    {"metadata":{"name":"terminating","deletionTimestamp":"2026-01-01T00:00:00Z"},
		     "status":{"phase":"Running","podIP":"10.0.0.5",
		      "conditions":[{"type":"Ready","status":"True"}]}},
		    {"metadata":{"name":"no-ip"},"status":{"phase":"Running","podIP":"",
		      "conditions":[{"type":"Ready","status":"True"}]}}
		  ]
		}`)
	})
	srv := httptest.NewServer(mux)
	defer srv.Close()

	reg := NewRegistry()
	d := NewDiscovery(DiscoveryConfig{
		APIBase:       srv.URL,
		TokenFile:     tokenPath,
		PoolName:      "asr-pool",
		PoolNamespace: "asrlab",
	}, reg, testLogger())

	n, err := d.Refresh(context.Background())
	if err != nil {
		t.Fatalf("Refresh: %v", err)
	}
	if n != 1 {
		t.Fatalf("endpoints = %d, want 1", n)
	}
	got := reg.List()
	if len(got) != 1 || got[0].Addr != "10.0.0.2:50051" {
		t.Fatalf("registry = %+v, want 10.0.0.2:50051", got)
	}
}

func TestDiscoveryKeepsEndpointsOnAPIError(t *testing.T) {
	tokenPath := filepath.Join(t.TempDir(), "token")
	if err := os.WriteFile(tokenPath, []byte("test-token"), 0o600); err != nil {
		t.Fatal(err)
	}
	poolOK := true
	mux := http.NewServeMux()
	mux.HandleFunc("/apis/inference.networking.k8s.io/v1/namespaces/asrlab/inferencepools/asr-pool",
		func(w http.ResponseWriter, r *http.Request) {
			if !poolOK {
				http.Error(w, "boom", http.StatusInternalServerError)
				return
			}
			fmt.Fprint(w, `{"spec":{"selector":{"matchLabels":{"app":"asr-worker"}},"targetPorts":[{"number":50051}]}}`)
		})
	mux.HandleFunc("/api/v1/namespaces/asrlab/pods", func(w http.ResponseWriter, r *http.Request) {
		fmt.Fprint(w, `{"items":[{"metadata":{"name":"ready"},"status":{"phase":"Running","podIP":"10.0.0.2","conditions":[{"type":"Ready","status":"True"}]}}]}`)
	})
	srv := httptest.NewServer(mux)
	defer srv.Close()

	reg := NewRegistry()
	d := NewDiscovery(DiscoveryConfig{
		APIBase: srv.URL, TokenFile: tokenPath,
		PoolName: "asr-pool", PoolNamespace: "asrlab",
	}, reg, testLogger())

	if _, err := d.Refresh(context.Background()); err != nil {
		t.Fatalf("initial Refresh: %v", err)
	}
	poolOK = false
	if _, err := d.Refresh(context.Background()); err == nil {
		t.Fatal("Refresh succeeded while API returned 500")
	}
	if n := reg.Len(); n != 1 {
		t.Fatalf("registry len after failure = %d, want previous 1", n)
	}
}

func TestDiscoveryRejectsPoolWithoutTargetPort(t *testing.T) {
	tokenPath := filepath.Join(t.TempDir(), "token")
	if err := os.WriteFile(tokenPath, []byte("test-token"), 0o600); err != nil {
		t.Fatal(err)
	}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		fmt.Fprint(w, `{"spec":{"selector":{"matchLabels":{"app":"asr-worker"}}}}`)
	}))
	defer srv.Close()

	d := NewDiscovery(DiscoveryConfig{
		APIBase: srv.URL, TokenFile: tokenPath,
		PoolName: "asr-pool", PoolNamespace: "asrlab",
	}, NewRegistry(), testLogger())
	if _, err := d.Refresh(context.Background()); err == nil {
		t.Fatal("Refresh succeeded without targetPorts")
	}
}
