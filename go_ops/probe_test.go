package main

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func TestProbeRunIsConcurrentAndKeepsIndependentErrors(t *testing.T) {
	started := make(chan string, 3)
	release := make(chan struct{})
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		started <- r.URL.Path
		<-release
		w.WriteHeader(http.StatusOK)
	}))
	defer server.Close()

	targets := []probeTarget{
		{Name: "a", URL: server.URL + "/a"},
		{Name: "b", URL: server.URL + "/b"},
		{Name: "c", URL: server.URL + "/c"},
	}
	resultCh := make(chan []probeResult, 1)
	go func() {
		resultCh <- prober{
			Client:      server.Client(),
			Timeout:     time.Second,
			MaxParallel: 3,
		}.run(targets)
	}()

	for range targets {
		select {
		case <-started:
		case <-time.After(time.Second):
			t.Fatal("probes did not start concurrently")
		}
	}
	close(release)
	results := <-resultCh
	if len(results) != 3 {
		t.Fatalf("expected 3 results, got %d", len(results))
	}
	for _, result := range results {
		if !result.OK {
			t.Fatalf("probe %s unexpectedly failed: %+v", result.Name, result)
		}
	}
}

func TestProbeFailureDoesNotBlockOthers(t *testing.T) {
	good := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))
	defer good.Close()
	bad := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Error(w, "unhealthy", http.StatusServiceUnavailable)
	}))
	defer bad.Close()

	results := prober{
		Client:      good.Client(),
		Timeout:     time.Second,
		MaxParallel: 2,
	}.run([]probeTarget{
		{Name: "good", URL: good.URL},
		{Name: "bad", URL: bad.URL},
	})
	if !results[0].OK {
		t.Fatalf("good probe failed: %+v", results[0])
	}
	if results[1].OK {
		t.Fatalf("bad probe unexpectedly passed: %+v", results[1])
	}
	if results[1].StatusCode != http.StatusServiceUnavailable {
		t.Fatalf("unexpected status code %d", results[1].StatusCode)
	}
}

func TestProbeTimeoutIncludesCause(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		time.Sleep(200 * time.Millisecond)
		w.WriteHeader(http.StatusOK)
	}))
	defer server.Close()

	result := (prober{
		Client:      server.Client(),
		Timeout:     20 * time.Millisecond,
		MaxParallel: 1,
	}).probeOne(probeTarget{Name: "slow", URL: server.URL})
	if result.OK {
		t.Fatal("slow probe should fail")
	}
	if !strings.Contains(strings.ToLower(result.Error), "deadline") {
		t.Fatalf("expected timeout cause, got %q", result.Error)
	}
}

func TestRenderProbeText(t *testing.T) {
	text := renderProbeText([]probeResult{
		{Name: "api", OK: true, StatusCode: 200, LatencyMS: 12},
		{Name: "kafka", OK: false, Error: "connection refused", LatencyMS: 4},
	})
	if !strings.Contains(text, "api") || !strings.Contains(text, "FAIL") {
		t.Fatalf("unexpected probe text: %s", text)
	}
	if !strings.Contains(text, "connection refused") {
		t.Fatalf("probe text did not include failure cause: %s", text)
	}
}
