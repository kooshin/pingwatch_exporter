package app

import (
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"

	"pingwatch_exporter/internal/config"
)

func TestHealthAndReadinessEndpoints(t *testing.T) {
	cfg := config.Defaults()
	registry := prometheus.NewRegistry()
	var healthy atomic.Bool
	var ready atomic.Bool
	healthy.Store(true)
	handler := newHTTPServer(cfg, registry, &healthy, ready.Load).Handler

	assertStatus(t, handler, "/healthz", http.StatusOK)
	assertStatus(t, handler, "/readyz", http.StatusServiceUnavailable)
	ready.Store(true)
	assertStatus(t, handler, "/readyz", http.StatusOK)
	healthy.Store(false)
	assertStatus(t, handler, "/healthz", http.StatusServiceUnavailable)
}

func TestMetricsRejectsExcessConcurrentScrape(t *testing.T) {
	cfg := config.Defaults()
	cfg.Server.MaxConcurrentScrape = 1
	registry := prometheus.NewRegistry()
	collector := &blockingCollector{
		entered: make(chan struct{}),
		release: make(chan struct{}),
	}
	registry.MustRegister(collector)
	var healthy atomic.Bool
	handler := newHTTPServer(cfg, registry, &healthy, func() bool { return false }).Handler

	firstDone := make(chan int, 1)
	go func() {
		recorder := httptest.NewRecorder()
		handler.ServeHTTP(recorder, httptest.NewRequest(http.MethodGet, "/metrics", nil))
		firstDone <- recorder.Code
	}()
	<-collector.entered

	recorder := httptest.NewRecorder()
	handler.ServeHTTP(recorder, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	if recorder.Code != http.StatusServiceUnavailable {
		t.Fatalf("second scrape returned %d, want 503", recorder.Code)
	}
	close(collector.release)
	if code := <-firstDone; code != http.StatusOK {
		t.Fatalf("first scrape returned %d, want 200", code)
	}
}

func TestReadinessDoesNotGatherRegistry(t *testing.T) {
	cfg := config.Defaults()
	registry := prometheus.NewRegistry()
	collector := &blockingCollector{
		entered: make(chan struct{}),
		release: make(chan struct{}),
	}
	registry.MustRegister(collector)
	var healthy atomic.Bool
	handler := newHTTPServer(cfg, registry, &healthy, func() bool { return true }).Handler

	done := make(chan int, 1)
	go func() {
		recorder := httptest.NewRecorder()
		handler.ServeHTTP(recorder, httptest.NewRequest(http.MethodGet, "/readyz", nil))
		done <- recorder.Code
	}()
	select {
	case code := <-done:
		if code != http.StatusOK {
			t.Fatalf("/readyz returned %d, want 200", code)
		}
	case <-time.After(time.Second):
		close(collector.release)
		t.Fatal("/readyz gathered the blocking metrics registry")
	}
}

type blockingCollector struct {
	entered chan struct{}
	release chan struct{}
}

func (c *blockingCollector) Describe(chan<- *prometheus.Desc) {}

func (c *blockingCollector) Collect(ch chan<- prometheus.Metric) {
	close(c.entered)
	<-c.release
	ch <- prometheus.MustNewConstMetric(
		prometheus.NewDesc("test_blocking_metric", "Test metric.", nil, nil),
		prometheus.GaugeValue,
		1,
	)
}

func assertStatus(t *testing.T, handler http.Handler, path string, want int) {
	t.Helper()
	recorder := httptest.NewRecorder()
	handler.ServeHTTP(recorder, httptest.NewRequest(http.MethodGet, path, nil))
	if recorder.Code != want {
		t.Fatalf("%s returned %d, want %d", path, recorder.Code, want)
	}
}

func TestPerTargetDNSSchedule(t *testing.T) {
	now := time.Now()
	next := map[string]time.Time{
		"due":   now.Add(-time.Millisecond),
		"later": now.Add(time.Minute),
	}
	due := dueDNSTargets(next, now)
	if _, ok := due["due"]; !ok || len(due) != 1 {
		t.Fatalf("unexpected due targets: %#v", due)
	}
	for range 100 {
		got := jitterDuration(time.Minute, "10%")
		if got < 54*time.Second || got > 66*time.Second {
			t.Fatalf("jittered duration %s is outside ±10%%", got)
		}
	}
}
