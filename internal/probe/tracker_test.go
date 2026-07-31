package probe

import (
	"context"
	"net/netip"
	"testing"
	"time"

	"pingwatch_exporter/internal/config"
	"pingwatch_exporter/internal/model"
)

type receiveObserver struct {
	nopObserver
	outcomes chan string
}

func (o *receiveObserver) Receive(_ model.Family, outcome string) {
	o.outcomes <- outcome
}

func TestTrackerBuffersReplyUntilSendIsConfirmed(t *testing.T) {
	cfg := config.Defaults()
	cfg.Tracker.EventQueueSize = 8
	endpoint := model.Endpoint{
		ID:      "endpoint-1",
		Address: netip.MustParseAddr("192.0.2.1"),
		Family:  model.IPv4,
		Timeout: 20 * time.Millisecond,
	}
	results := make(chan model.ProbeResult, 2)
	observer := &receiveObserver{outcomes: make(chan string, 3)}
	engine := &Engine{
		cfg:        cfg,
		endpoints:  []model.Endpoint{endpoint},
		results:    results,
		observer:   observer,
		instanceID: 42,
		events:     make(chan trackerEvent, cfg.Tracker.EventQueueSize),
	}

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		done <- engine.runTracker(ctx)
	}()

	startedAt := time.Now()
	writeStartedAt := startedAt.Add(500 * time.Microsecond)
	sentAt := startedAt.Add(2 * time.Millisecond)
	request := sendRequest{endpoint: endpoint, probeID: 1, at: startedAt}
	engine.events <- trackerEvent{
		kind: eventSendStarted, request: request, startedAt: startedAt,
	}

	engine.events <- trackerEvent{
		kind:       eventReply,
		receivedAt: startedAt.Add(time.Millisecond),
		source:     endpoint.Address,
		family:     endpoint.Family,
		instanceID: engine.instanceID,
		probeID:    request.probeID,
	}
	engine.events <- trackerEvent{
		kind: eventSent, request: request, startedAt: writeStartedAt, sentAt: sentAt,
	}

	select {
	case result := <-results:
		if result.Outcome != model.Success {
			t.Fatalf("first outcome = %q, want %q", result.Outcome, model.Success)
		}
		if result.SentAt != sentAt {
			t.Fatalf("SentAt = %s, want successful send time %s", result.SentAt, sentAt)
		}
		if result.RTT != 500*time.Microsecond {
			t.Fatalf("RTT = %s, want %s", result.RTT, 500*time.Microsecond)
		}
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for success result")
	}
	select {
	case outcome := <-observer.outcomes:
		if outcome != "matched" {
			t.Fatalf("first receive outcome = %q, want matched", outcome)
		}
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for matched classification")
	}

	engine.events <- trackerEvent{
		kind:       eventReply,
		receivedAt: startedAt.Add(time.Millisecond),
		source:     endpoint.Address,
		family:     endpoint.Family,
		instanceID: engine.instanceID,
		probeID:    request.probeID,
	}
	select {
	case outcome := <-observer.outcomes:
		if outcome != "duplicate" {
			t.Fatalf("second receive outcome = %q, want duplicate", outcome)
		}
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for duplicate classification")
	}

	select {
	case result := <-results:
		t.Fatalf("probe completed twice; second outcome = %q", result.Outcome)
	case <-time.After(endpoint.Timeout + 450*time.Millisecond):
	}

	cancel()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("tracker stopped with error: %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("tracker did not stop")
	}
}

func TestTrackerEvictsRecentSuccessWithoutPendingDeadlines(t *testing.T) {
	cfg := config.Defaults()
	cfg.Probe.Timeout.Duration = time.Millisecond
	cfg.Tracker.EventQueueSize = 8
	cfg.Limits.MaxEndpoints = 10
	endpoint := model.Endpoint{
		ID:      "endpoint-1",
		Address: netip.MustParseAddr("192.0.2.1"),
		Family:  model.IPv4,
		Timeout: time.Millisecond,
	}
	results := make(chan model.ProbeResult, 1)
	observer := &receiveObserver{outcomes: make(chan string, 2)}
	engine := &Engine{
		cfg:        cfg,
		endpoints:  []model.Endpoint{endpoint},
		results:    results,
		observer:   observer,
		instanceID: 42,
		events:     make(chan trackerEvent, cfg.Tracker.EventQueueSize),
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan error, 1)
	go func() {
		done <- engine.runTracker(ctx)
	}()

	sentAt := time.Now()
	request := sendRequest{endpoint: endpoint, probeID: 1, at: sentAt}
	engine.events <- trackerEvent{
		kind: eventSendStarted, request: request, startedAt: sentAt,
	}
	engine.events <- trackerEvent{
		kind: eventSent, request: request, startedAt: sentAt, sentAt: sentAt,
	}
	reply := trackerEvent{
		kind:       eventReply,
		receivedAt: sentAt,
		source:     endpoint.Address,
		family:     endpoint.Family,
		instanceID: engine.instanceID,
		probeID:    request.probeID,
	}
	engine.events <- reply

	select {
	case outcome := <-observer.outcomes:
		if outcome != "matched" {
			t.Fatalf("first receive outcome = %q, want matched", outcome)
		}
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for matched receive")
	}
	select {
	case <-results:
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for success result")
	}

	time.Sleep(650 * time.Millisecond)
	reply.receivedAt = time.Now()
	engine.events <- reply
	select {
	case outcome := <-observer.outcomes:
		if outcome != "unknown" {
			t.Fatalf("receive outcome after cache TTL = %q, want unknown", outcome)
		}
	case <-time.After(time.Second):
		t.Fatal("recent success was not evicted")
	}

	cancel()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("tracker stopped with error: %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("tracker did not stop")
	}
}

func TestTrackerSendFailureWinsOverBufferedReply(t *testing.T) {
	cfg := config.Defaults()
	cfg.Tracker.EventQueueSize = 8
	endpoint := model.Endpoint{
		ID:      "endpoint-1",
		Address: netip.MustParseAddr("192.0.2.1"),
		Family:  model.IPv4,
		Timeout: 20 * time.Millisecond,
	}
	results := make(chan model.ProbeResult, 2)
	observer := &receiveObserver{outcomes: make(chan string, 2)}
	engine := &Engine{
		cfg:        cfg,
		endpoints:  []model.Endpoint{endpoint},
		results:    results,
		observer:   observer,
		instanceID: 42,
		events:     make(chan trackerEvent, cfg.Tracker.EventQueueSize),
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan error, 1)
	go func() {
		done <- engine.runTracker(ctx)
	}()

	startedAt := time.Now()
	request := sendRequest{endpoint: endpoint, probeID: 1, at: startedAt}
	engine.events <- trackerEvent{
		kind: eventSendStarted, request: request, startedAt: startedAt,
	}
	engine.events <- trackerEvent{
		kind: eventReply, receivedAt: startedAt.Add(time.Millisecond),
		source: endpoint.Address, family: endpoint.Family,
		instanceID: engine.instanceID, probeID: request.probeID,
	}
	engine.events <- trackerEvent{
		kind: eventMissing, request: request, reason: "send_error",
	}

	select {
	case result := <-results:
		if result.Outcome != model.Missing || result.Reason != "send_error" {
			t.Fatalf("result = %q/%q, want missing/send_error", result.Outcome, result.Reason)
		}
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for missing result")
	}
	select {
	case result := <-results:
		t.Fatalf("probe completed twice; second outcome = %q", result.Outcome)
	case <-time.After(endpoint.Timeout + 450*time.Millisecond):
	}

	cancel()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("tracker stopped with error: %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("tracker did not stop")
	}
}

func TestTrackerReplyDeadlineBoundary(t *testing.T) {
	tests := []struct {
		name        string
		replyOffset time.Duration
		wantOutcome model.Outcome
		wantReceive string
	}{
		{name: "exact deadline", replyOffset: 10 * time.Millisecond, wantOutcome: model.Success, wantReceive: "matched"},
		{name: "after deadline", replyOffset: 10*time.Millisecond + time.Nanosecond, wantOutcome: model.Timeout, wantReceive: "late"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			cfg := config.Defaults()
			cfg.Tracker.EventQueueSize = 8
			endpoint := model.Endpoint{
				ID:      "endpoint-1",
				Address: netip.MustParseAddr("192.0.2.1"),
				Family:  model.IPv4,
				Timeout: 10 * time.Millisecond,
			}
			results := make(chan model.ProbeResult, 1)
			observer := &receiveObserver{outcomes: make(chan string, 1)}
			engine := &Engine{
				cfg: cfg, endpoints: []model.Endpoint{endpoint}, results: results,
				observer: observer, instanceID: 42,
				events: make(chan trackerEvent, cfg.Tracker.EventQueueSize),
			}

			ctx, cancel := context.WithCancel(context.Background())
			done := make(chan error, 1)
			go func() {
				done <- engine.runTracker(ctx)
			}()

			sentAt := time.Now()
			request := sendRequest{endpoint: endpoint, probeID: 1, at: sentAt}
			engine.events <- trackerEvent{
				kind: eventSendStarted, request: request, startedAt: sentAt,
			}
			engine.events <- trackerEvent{
				kind: eventSent, request: request, startedAt: sentAt, sentAt: sentAt,
			}
			engine.events <- trackerEvent{
				kind: eventReply, receivedAt: sentAt.Add(test.replyOffset),
				source: endpoint.Address, family: endpoint.Family,
				instanceID: engine.instanceID, probeID: request.probeID,
			}

			select {
			case outcome := <-observer.outcomes:
				if outcome != test.wantReceive {
					t.Fatalf("receive outcome = %q, want %q", outcome, test.wantReceive)
				}
			case <-time.After(time.Second):
				t.Fatal("timed out waiting for receive classification")
			}
			select {
			case result := <-results:
				if result.Outcome != test.wantOutcome {
					t.Fatalf("result = %q, want %q", result.Outcome, test.wantOutcome)
				}
			case <-time.After(time.Second):
				t.Fatal("timed out waiting for probe result")
			}

			cancel()
			select {
			case err := <-done:
				if err != nil {
					t.Fatalf("tracker stopped with error: %v", err)
				}
			case <-time.After(time.Second):
				t.Fatal("tracker did not stop")
			}
		})
	}
}
