package aggregate

import (
	"net/netip"
	"testing"
	"time"

	"pingwatch_exporter/internal/model"
)

func TestFinalizedMinuteUsesSentAtAndCountsOutcomes(t *testing.T) {
	window := time.Date(2026, 7, 26, 12, 0, 0, 0, time.UTC)
	endpoint := model.Endpoint{
		ID: "endpoint-1", Group: "core", Hostname: "router-1", Target: "192.0.2.1",
		Address: netip.MustParseAddr("192.0.2.1"), Family: model.IPv4,
		ActivatedAt: window.Add(-time.Minute),
	}
	aggregator := New([]model.Endpoint{endpoint}, 2*time.Second, nil)
	for second := 0; second < 58; second++ {
		sent := window.Add(time.Duration(second) * time.Second)
		aggregator.Add(model.ProbeResult{
			Endpoint: endpoint, ProbeID: uint64(second + 1), Outcome: model.Success,
			ScheduledAt: sent.Add(-10 * time.Millisecond), SentAt: sent, RTT: 10 * time.Millisecond,
		})
	}
	aggregator.Add(model.ProbeResult{
		Endpoint: endpoint, ProbeID: 59, Outcome: model.Timeout,
		ScheduledAt: window.Add(58 * time.Second), SentAt: window.Add(58 * time.Second),
	})
	aggregator.Add(model.ProbeResult{
		Endpoint: endpoint, ProbeID: 60, Outcome: model.Missing,
		ScheduledAt: window.Add(59 * time.Second), Reason: "queue_full",
	})
	aggregator.finalize(window.Add(time.Minute + 3*time.Second))
	snapshot := aggregator.Snapshot()
	if snapshot == nil || !snapshot.WindowStart.Equal(window) || len(snapshot.Samples) != 1 {
		t.Fatalf("unexpected snapshot: %#v", snapshot)
	}
	counts := snapshot.Samples[0].Counts
	if counts.Success != 58 || counts.Timeout != 1 || counts.Missing != 1 {
		t.Fatalf("unexpected counts: %+v", counts)
	}
}

func TestPartialMinuteIsOmitted(t *testing.T) {
	window := time.Date(2026, 7, 26, 12, 0, 0, 0, time.UTC)
	endpoint := model.Endpoint{
		ID: "endpoint-1", Address: netip.MustParseAddr("192.0.2.1"), Family: model.IPv4,
		ActivatedAt: window.Add(30 * time.Second),
	}
	aggregator := New([]model.Endpoint{endpoint}, time.Second, nil)
	aggregator.finalize(window.Add(time.Minute + 2*time.Second))
	snapshot := aggregator.Snapshot()
	if snapshot == nil || len(snapshot.Samples) != 0 {
		t.Fatalf("partial endpoint was published: %#v", snapshot)
	}
}

func TestCanceledOpportunityMakesMinutePartial(t *testing.T) {
	window := time.Date(2026, 7, 26, 12, 0, 0, 0, time.UTC)
	endpoint := model.Endpoint{
		ID: "endpoint-1", Address: netip.MustParseAddr("192.0.2.1"), Family: model.IPv4,
		ActivatedAt: window.Add(-time.Minute),
	}
	aggregator := NewWithSendLag([]model.Endpoint{endpoint}, 100*time.Millisecond, nil)
	scheduled := model.ProbeResult{
		Endpoint: endpoint, ProbeID: 1, Outcome: model.Scheduled, ScheduledAt: window.Add(time.Second),
	}
	aggregator.Add(scheduled)
	scheduled.Outcome = model.Canceled
	aggregator.Add(scheduled)
	aggregator.finalize(window.Add(time.Minute + time.Second))
	snapshot := aggregator.Snapshot()
	if snapshot == nil || len(snapshot.Samples) != 0 {
		t.Fatalf("canceled minute was published: %#v", snapshot)
	}
}

func TestEmptyRuntimeStillAdvancesWindow(t *testing.T) {
	window := time.Date(2026, 7, 26, 12, 0, 0, 0, time.UTC)
	aggregator := NewWithSendLag(nil, 100*time.Millisecond, nil)
	aggregator.finalize(window.Add(time.Minute + time.Second))
	snapshot := aggregator.Snapshot()
	if snapshot == nil || !snapshot.WindowStart.Equal(window) || len(snapshot.Samples) != 0 {
		t.Fatalf("unexpected empty snapshot: %#v", snapshot)
	}
}

func TestFinalizeWaitsForEveryScheduledOpportunity(t *testing.T) {
	window := time.Date(2026, 7, 26, 12, 0, 0, 0, time.UTC)
	endpoint := model.Endpoint{
		ID: "endpoint-1", Generation: 1,
		Address: netip.MustParseAddr("192.0.2.1"), Family: model.IPv4,
		ActivatedAt: window.Add(-time.Minute),
	}
	aggregator := NewWithSendLag([]model.Endpoint{endpoint}, 100*time.Millisecond, nil)
	scheduled := model.ProbeResult{
		Endpoint: endpoint, ProbeID: 1, Outcome: model.Scheduled,
		ScheduledAt: window.Add(59 * time.Second),
	}
	aggregator.Add(scheduled)
	aggregator.finalize(window.Add(time.Minute + time.Second))
	if snapshot := aggregator.Snapshot(); snapshot != nil {
		t.Fatalf("published a window with an unfinished opportunity: %#v", snapshot)
	}

	scheduled.Outcome = model.Missing
	aggregator.Add(scheduled)
	aggregator.finalize(window.Add(time.Minute + time.Second))
	if snapshot := aggregator.Snapshot(); snapshot == nil || !snapshot.WindowStart.Equal(window) {
		t.Fatalf("window was not published after completion: %#v", snapshot)
	}
}

func TestFinalizationReclaimsRemovedMembersAndProbeBookkeeping(t *testing.T) {
	window := time.Date(2026, 7, 26, 12, 0, 0, 0, time.UTC)
	endpoint := model.Endpoint{
		ID: "endpoint-1", Generation: 1,
		Address: netip.MustParseAddr("192.0.2.1"), Family: model.IPv4,
		ActivatedAt: window.Add(-time.Minute),
	}
	aggregator := NewWithSendLag([]model.Endpoint{endpoint}, 100*time.Millisecond, nil)
	result := model.ProbeResult{
		Endpoint: endpoint, ProbeID: 1, Outcome: model.Success,
		ScheduledAt: window.Add(time.Second), SentAt: window.Add(time.Second),
	}
	aggregator.Add(result)
	aggregator.ReplaceEndpoints(nil, window.Add(30*time.Second))
	aggregator.finalize(window.Add(time.Minute + time.Second))

	if len(aggregator.members) != 0 {
		t.Fatalf("retained %d removed members after their last window", len(aggregator.members))
	}
	if len(aggregator.opportunities) != 0 {
		t.Fatalf("retained %d completed opportunities", len(aggregator.opportunities))
	}
	if len(aggregator.buckets) != 0 {
		t.Fatalf("retained %d finalized buckets", len(aggregator.buckets))
	}
}

func TestResultsForPublishedWindowsDoNotRecreateHistory(t *testing.T) {
	window := time.Date(2026, 7, 26, 12, 0, 0, 0, time.UTC)
	endpoint := model.Endpoint{
		ID: "endpoint-1", Generation: 1,
		Address: netip.MustParseAddr("192.0.2.1"), Family: model.IPv4,
		ActivatedAt: window.Add(-time.Minute),
	}
	aggregator := NewWithSendLag([]model.Endpoint{endpoint}, 100*time.Millisecond, nil)
	aggregator.finalize(window.Add(time.Minute + time.Second))
	for id := uint64(1); id <= 100; id++ {
		aggregator.Add(model.ProbeResult{
			Endpoint: endpoint, ProbeID: id, Outcome: model.Scheduled,
			ScheduledAt: window.Add(time.Second),
		})
	}
	if len(aggregator.buckets) != 0 || len(aggregator.opportunities) != 0 {
		t.Fatalf("old results recreated state: buckets=%d opportunities=%d",
			len(aggregator.buckets), len(aggregator.opportunities))
	}
}
