package probe

import (
	"bytes"
	"context"
	"encoding/binary"
	"net"
	"net/netip"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"pingwatch_exporter/internal/config"
	"pingwatch_exporter/internal/model"
)

func TestProcessIdentityRejectsZeroAndIsSharedAcrossGenerations(t *testing.T) {
	var random [16]byte
	binary.BigEndian.PutUint64(random[8:], 42)
	identity, err := newProcessIdentity(bytes.NewReader(random[:]))
	if err != nil {
		t.Fatal(err)
	}
	if identity.instanceID != 42 {
		t.Fatalf("instance ID = %d, want 42", identity.instanceID)
	}

	first := &Engine{generation: 1, instanceID: identity.instanceID, nextID: &identity.nextID}
	second := &Engine{generation: 2, instanceID: identity.instanceID, nextID: &identity.nextID}

	if first.instanceID != second.instanceID {
		t.Fatalf("instance ID changed across generations: %d != %d", first.instanceID, second.instanceID)
	}
	if got := first.nextID.Add(1); got != 1 {
		t.Fatalf("first probe ID = %d, want 1", got)
	}
	if got := second.nextID.Add(1); got != 2 {
		t.Fatalf("second generation probe ID = %d, want 2", got)
	}
}

func TestProcessIdentityReturnsRandomSourceError(t *testing.T) {
	if _, err := newProcessIdentity(bytes.NewReader(nil)); err == nil {
		t.Fatal("expected random source error")
	}
}

func TestSendWindowExpiredBoundary(t *testing.T) {
	scheduledAt := time.Now()
	maxSendLag := 100 * time.Millisecond

	tests := []struct {
		name    string
		now     time.Time
		expired bool
	}{
		{name: "before schedule", now: scheduledAt.Add(-time.Millisecond), expired: false},
		{name: "exact deadline", now: scheduledAt.Add(maxSendLag), expired: false},
		{name: "after deadline", now: scheduledAt.Add(maxSendLag + time.Nanosecond), expired: true},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			if got := sendWindowExpired(scheduledAt, test.now, maxSendLag); got != test.expired {
				t.Fatalf("sendWindowExpired() = %t, want %t", got, test.expired)
			}
		})
	}
}

type delayedDeadlineConn struct {
	delay      time.Duration
	writes     atomic.Int32
	mu         sync.Mutex
	writeTimes []time.Time
}

func (*delayedDeadlineConn) ReadFrom([]byte) (int, net.Addr, error) {
	return 0, nil, net.ErrClosed
}
func (c *delayedDeadlineConn) WriteTo(buffer []byte, _ net.Addr) (int, error) {
	c.writes.Add(1)
	c.mu.Lock()
	c.writeTimes = append(c.writeTimes, time.Now())
	c.mu.Unlock()
	return len(buffer), nil
}
func (*delayedDeadlineConn) Close() error                    { return nil }
func (*delayedDeadlineConn) LocalAddr() net.Addr             { return nil }
func (*delayedDeadlineConn) SetDeadline(time.Time) error     { return nil }
func (*delayedDeadlineConn) SetReadDeadline(time.Time) error { return nil }
func (c *delayedDeadlineConn) SetWriteDeadline(time.Time) error {
	time.Sleep(c.delay)
	return nil
}

func (c *delayedDeadlineConn) times() []time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return append([]time.Time(nil), c.writeTimes...)
}

func TestSenderAbandonsProbeWhenPreparationMissesSendWindow(t *testing.T) {
	cfg := config.Defaults()
	cfg.Scheduler.MaxSendLag.Duration = 30 * time.Millisecond
	cfg.Tracker.EventQueueSize = 8
	endpoint := model.Endpoint{
		Address:     netip.MustParseAddr("192.0.2.1"),
		Family:      model.IPv4,
		Timeout:     time.Second,
		PayloadSize: 56,
	}
	request := sendRequest{
		endpoint: endpoint,
		probeID:  1,
		at:       time.Now().Add(10 * time.Millisecond),
	}
	conn := &delayedDeadlineConn{delay: 75 * time.Millisecond}
	worker := &socketWorker{
		conn: conn,
		send: make(chan sendRequest, 1),
	}
	engine := &Engine{
		cfg:        cfg,
		observer:   nopObserver{},
		instanceID: 42,
		events:     make(chan trackerEvent, cfg.Tracker.EventQueueSize),
		fatal:      make(chan error, 1),
	}

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		done <- engine.runSender(ctx, worker)
	}()
	worker.send <- request

	started := <-engine.events
	if started.kind != eventSendStarted {
		t.Fatalf("first event = %d, want eventSendStarted", started.kind)
	}
	missing := <-engine.events
	if missing.kind != eventMissing || missing.reason != "send_lag" {
		t.Fatalf("second event = %d/%q, want eventMissing/send_lag", missing.kind, missing.reason)
	}
	if writes := conn.writes.Load(); writes != 0 {
		t.Fatalf("WriteTo called %d times after send window expired", writes)
	}

	cancel()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("sender stopped with error: %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("sender did not stop")
	}
}

func TestSenderDrainsConcentratedRequestsWithoutArtificialDelay(t *testing.T) {
	cfg := config.Defaults()
	cfg.Scheduler.MaxSendLag.Duration = time.Second
	cfg.Tracker.EventQueueSize = 32
	endpoint := model.Endpoint{
		Address:     netip.MustParseAddr("192.0.2.1"),
		Family:      model.IPv4,
		Timeout:     time.Second,
		PayloadSize: 56,
	}
	conn := &delayedDeadlineConn{}
	worker := &socketWorker{
		conn: conn,
		send: make(chan sendRequest, 6),
	}
	engine := &Engine{
		cfg:        cfg,
		observer:   nopObserver{},
		instanceID: 42,
		events:     make(chan trackerEvent, cfg.Tracker.EventQueueSize),
		fatal:      make(chan error, 1),
	}

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		done <- engine.runSender(ctx, worker)
	}()

	scheduledAt := time.Now()
	for id := uint64(1); id <= 6; id++ {
		worker.send <- sendRequest{endpoint: endpoint, probeID: id, at: scheduledAt}
	}
	deadline := time.Now().Add(time.Second)
	for conn.writes.Load() < 6 && time.Now().Before(deadline) {
		time.Sleep(100 * time.Microsecond)
	}
	times := conn.times()
	if len(times) != 6 {
		t.Fatalf("WriteTo called %d times, want 6", len(times))
	}
	if elapsed := times[len(times)-1].Sub(times[0]); elapsed > 20*time.Millisecond {
		t.Fatalf("concentrated requests took %s, want no artificial pacing", elapsed)
	}

	cancel()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("sender stopped with error: %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("sender did not stop")
	}
}
