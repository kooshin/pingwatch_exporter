package probe

import (
	"fmt"
	"testing"
	"time"

	"pingwatch_exporter/internal/model"
)

func TestPhaseStableAndBounded(t *testing.T) {
	first := Phase("group\x00target\x00192.0.2.1\x00ipv4\x00key", time.Second)
	second := Phase("group\x00target\x00192.0.2.1\x00ipv4\x00key", time.Second)
	if first != second {
		t.Fatalf("phase changed: %s != %s", first, second)
	}
	if first < 0 || first >= time.Second {
		t.Fatalf("phase out of range: %s", first)
	}
}

func TestPhaseDistributionForFiveThousandEndpoints(t *testing.T) {
	const endpoints = 5000
	bins := make([]int, 1000)
	for i := 0; i < endpoints; i++ {
		key := fmt.Sprintf("group\x00target-%04d\x00192.0.2.%d\x00ipv4\x00ipv4\x00auto\x00auto", i, i)
		bins[Phase(key, time.Second)/time.Millisecond]++
	}

	nonEmpty := 0
	maximum := 0
	for _, count := range bins {
		if count > 0 {
			nonEmpty++
		}
		if count > maximum {
			maximum = count
		}
	}
	if nonEmpty < 980 {
		t.Fatalf("only %d/1000 millisecond bins used", nonEmpty)
	}
	if maximum > 16 {
		t.Fatalf("phase concentration too high: maximum %d endpoints in one millisecond", maximum)
	}
}

func TestDrainDueMarksEveryStaleOpportunityWithoutCatchUpSend(t *testing.T) {
	base := time.Now()
	endpoint := model.Endpoint{ID: "endpoint-1"}
	schedule := scheduleHeap{&scheduleItem{endpoint: endpoint, next: base}}

	var scheduled []time.Time
	var stale []bool
	drainDue(&schedule, base.Add(2250*time.Millisecond), time.Second, 100*time.Millisecond, func(_ model.Endpoint, at time.Time, missed bool) {
		scheduled = append(scheduled, at)
		stale = append(stale, missed)
	})

	if len(scheduled) != 3 {
		t.Fatalf("visited %d opportunities, want 3", len(scheduled))
	}
	for i, missed := range stale {
		if !missed {
			t.Fatalf("opportunity %d was treated as sendable catch-up work", i)
		}
	}
	if got, want := schedule[0].next, base.Add(3*time.Second); !got.Equal(want) {
		t.Fatalf("next schedule = %s, want %s", got, want)
	}
}

func TestSchedulerClockJumpAndReanchor(t *testing.T) {
	base := time.Now()
	previous := clockSample{
		monotonic: base,
		wall:      time.Unix(1_000, 0).UTC(),
	}
	normal := clockSample{
		monotonic: base.Add(time.Second),
		wall:      previous.wall.Add(time.Second),
	}
	forward := clockSample{
		monotonic: base.Add(2 * time.Second),
		wall:      previous.wall.Add(5 * time.Second),
	}
	backward := clockSample{
		monotonic: base.Add(2 * time.Second),
		wall:      previous.wall.Add(-3 * time.Second),
	}
	if schedulerClockJumped(previous, normal, time.Second) {
		t.Fatal("normal clock progress was classified as a jump")
	}
	if !schedulerClockJumped(previous, forward, time.Second) {
		t.Fatal("forward clock jump was not detected")
	}
	if !schedulerClockJumped(previous, backward, time.Second) {
		t.Fatal("backward clock jump was not detected")
	}

	endpoint := model.Endpoint{ID: "endpoint-1", PhaseKey: "stable-phase"}
	for _, current := range []clockSample{forward, backward} {
		schedule := newSchedule([]model.Endpoint{endpoint}, time.Second, current)
		delay := schedule[0].next.Sub(current.monotonic)
		if delay <= 0 || delay >= 2*time.Second {
			t.Fatalf("reanchored delay = %s, want next regular phased occurrence", delay)
		}
	}
}
