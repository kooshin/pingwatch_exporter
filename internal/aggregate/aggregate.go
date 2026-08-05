package aggregate

import (
	"context"
	"fmt"
	"maps"
	"sort"
	"sync"
	"time"

	"pingwatch_exporter/internal/model"
)

type Counts struct {
	Success uint64
	Timeout uint64
	Missing uint64
	RTTSum  time.Duration
}

type Sample struct {
	Endpoint model.Endpoint
	Counts   Counts
}

type Snapshot struct {
	WindowStart time.Time
	Samples     []Sample
}

type State struct {
	Endpoint    model.Endpoint
	Initialized bool
	Up          bool
}

type membership struct {
	endpoint model.Endpoint
	added    time.Time
	removed  time.Time
	active   bool
}

type endpointWindow struct {
	counts     Counts
	unfinished int
	partial    bool
}

type windowBucket struct {
	endpoints  map[string]*endpointWindow
	finalizeAt time.Time
}

type opportunity struct {
	endpointID string
	window     time.Time
	done       bool
}

type Aggregator struct {
	mu            sync.RWMutex
	members       map[string]membership
	state         map[string]State
	buckets       map[time.Time]*windowBucket
	opportunities map[string]opportunity
	snapshot      *Snapshot
	lastWindow    time.Time
	safety        time.Duration
	maxSendLag    time.Duration
	clockJump     func(string)
	lastWall      time.Time
	lastMonotonic time.Time
	skipBefore    time.Time
}

func New(endpoints []model.Endpoint, _ time.Duration, clockJump func(string)) *Aggregator {
	return NewWithSendLag(endpoints, 100*time.Millisecond, clockJump)
}

func NewWithSendLag(endpoints []model.Endpoint, maxSendLag time.Duration, clockJump func(string)) *Aggregator {
	now := time.Now()
	a := &Aggregator{
		members: make(map[string]membership), state: make(map[string]State),
		buckets: make(map[time.Time]*windowBucket), opportunities: make(map[string]opportunity),
		safety: 400 * time.Millisecond, maxSendLag: maxSendLag, clockJump: clockJump,
		lastWall: now, lastMonotonic: now,
	}
	a.ReplaceEndpoints(endpoints, now.UTC())
	return a
}

func (a *Aggregator) Run(ctx context.Context, results <-chan model.ProbeResult) error {
	ticker := time.NewTicker(200 * time.Millisecond)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return nil
		case result := <-results:
			a.Add(result)
		case now := <-ticker.C:
			a.detectClockJump(now)
			a.finalize(now.UTC())
		}
	}
}

func probeKey(result model.ProbeResult) string {
	return fmt.Sprintf("%d\x00%s\x00%d", result.Endpoint.Generation, result.Endpoint.ID, result.ProbeID)
}

func endpointKey(endpoint model.Endpoint) string {
	return fmt.Sprintf("%d\x00%s", endpoint.Generation, endpoint.ID)
}

func (a *Aggregator) bucket(window time.Time) *windowBucket {
	b := a.buckets[window]
	if b == nil {
		b = &windowBucket{
			endpoints:  make(map[string]*endpointWindow),
			finalizeAt: window.Add(time.Minute).Add(a.maxSendLag).Add(a.safety),
		}
		a.buckets[window] = b
	}
	return b
}

func endpointBucket(bucket *windowBucket, id string) *endpointWindow {
	item := bucket.endpoints[id]
	if item == nil {
		item = &endpointWindow{}
		bucket.endpoints[id] = item
	}
	return item
}

func resultWindow(result model.ProbeResult) time.Time {
	at := result.ScheduledAt
	if (result.Outcome == model.Success || result.Outcome == model.Timeout) && !result.SentAt.IsZero() {
		at = result.SentAt
	}
	return at.UTC().Truncate(time.Minute)
}

func (a *Aggregator) Add(result model.ProbeResult) {
	if result.ScheduledAt.IsZero() {
		return
	}
	a.mu.Lock()
	defer a.mu.Unlock()

	key := probeKey(result)
	if result.Outcome == model.Scheduled {
		if _, exists := a.opportunities[key]; exists {
			return
		}
		window := result.ScheduledAt.UTC().Truncate(time.Minute)
		if a.discarded(window) {
			return
		}
		id := endpointKey(result.Endpoint)
		endpointBucket(a.bucket(window), id).unfinished++
		a.opportunities[key] = opportunity{endpointID: id, window: window}
		return
	}

	record, exists := a.opportunities[key]
	if !exists {
		// Preserve compatibility for callers that only submit terminal events.
		window := resultWindow(result)
		if a.discarded(window) {
			a.updateState(result)
			return
		}
		id := endpointKey(result.Endpoint)
		endpointBucket(a.bucket(window), id).unfinished++
		record = opportunity{endpointID: id, window: window}
		a.opportunities[key] = record
	}
	if record.done {
		return
	}
	a.updateState(result)

	attributed := resultWindow(result)
	original := endpointBucket(a.bucket(record.window), record.endpointID)
	if original.unfinished > 0 {
		original.unfinished--
	}
	target := original
	if attributed != record.window && result.Outcome != model.Canceled {
		target = endpointBucket(a.bucket(attributed), endpointKey(result.Endpoint))
	}
	if result.Outcome == model.Canceled {
		original.partial = true
	} else {
		switch result.Outcome {
		case model.Success:
			target.counts.Success++
			target.counts.RTTSum += result.RTT
		case model.Timeout:
			target.counts.Timeout++
		case model.Missing:
			target.counts.Missing++
		}
	}
	if !result.Deadline.IsZero() {
		finalizeAt := result.Deadline.Add(a.safety)
		b := a.bucket(attributed)
		if finalizeAt.After(b.finalizeAt) {
			b.finalizeAt = finalizeAt
		}
	}
	record.done = true
	a.opportunities[key] = record
}

// updateState is intentionally independent of minute publication. Results
// from a discarded clock-jump window may still be the latest valid endpoint
// observation.
func (a *Aggregator) updateState(result model.ProbeResult) {
	if result.Outcome != model.Success && result.Outcome != model.Timeout {
		return
	}
	id := endpointKey(result.Endpoint)
	if member, active := a.members[id]; active && member.active {
		a.state[id] = State{
			Endpoint: member.endpoint, Initialized: true, Up: result.Outcome == model.Success,
		}
	}
}

func (a *Aggregator) discarded(window time.Time) bool {
	if !a.lastWindow.IsZero() && !window.After(a.lastWindow) {
		return true
	}
	return !a.skipBefore.IsZero() && window.Before(a.skipBefore)
}

func (a *Aggregator) ReplaceEndpoints(endpoints []model.Endpoint, now time.Time) {
	a.mu.Lock()
	defer a.mu.Unlock()
	next := make(map[string]struct{}, len(endpoints))
	for _, endpoint := range endpoints {
		id := endpointKey(endpoint)
		next[id] = struct{}{}
		if old, ok := a.members[id]; ok && old.active {
			endpoint.ActivatedAt = old.added
			old.endpoint, old.active = endpoint, true
			a.members[id] = old
			continue
		}
		added := endpoint.ActivatedAt
		if added.IsZero() {
			added = now
		}
		a.members[id] = membership{endpoint: endpoint, added: added, active: true}
		a.state[id] = State{Endpoint: endpoint}
	}
	for id, old := range a.members {
		if _, ok := next[id]; !ok && old.active {
			old.active, old.removed = false, now
			a.members[id] = old
			delete(a.state, id)
			if bucket := a.buckets[now.UTC().Truncate(time.Minute)]; bucket != nil {
				endpointBucket(bucket, id).partial = true
			}
		}
	}
}

func (a *Aggregator) finalize(now time.Time) {
	a.mu.Lock()
	defer a.mu.Unlock()
	candidate := now.Add(-(a.maxSendLag + a.safety)).Truncate(time.Minute).Add(-time.Minute)
	if !a.skipBefore.IsZero() && !candidate.Before(a.skipBefore) && a.lastWindow.Before(a.skipBefore.Add(-time.Minute)) {
		a.lastWindow = a.skipBefore.Add(-time.Minute)
	}
	if !candidate.After(a.lastWindow) {
		return
	}
	start := a.lastWindow.Add(time.Minute)
	if a.lastWindow.IsZero() {
		// The process startup minute is necessarily partial.
		start = candidate
	}
	for window := start; !window.After(candidate); window = window.Add(time.Minute) {
		bucket := a.bucket(window)
		if now.Before(bucket.finalizeAt) {
			break
		}
		unfinished := false
		for _, item := range bucket.endpoints {
			if item.unfinished != 0 {
				unfinished = true
				break
			}
		}
		if unfinished {
			break
		}
		snapshot := Snapshot{WindowStart: window}
		end := window.Add(time.Minute)
		for id, member := range a.members {
			if member.added.After(window) || (!member.removed.IsZero() && member.removed.Before(end)) {
				continue
			}
			item := bucket.endpoints[id]
			if item == nil {
				item = &endpointWindow{}
			}
			if item.unfinished != 0 || item.partial {
				continue
			}
			snapshot.Samples = append(snapshot.Samples, Sample{Endpoint: member.endpoint, Counts: item.counts})
		}
		sort.Slice(snapshot.Samples, func(i, j int) bool {
			return snapshot.Samples[i].Endpoint.ID < snapshot.Samples[j].Endpoint.ID
		})
		a.snapshot = &snapshot
		a.lastWindow = window
		delete(a.buckets, window)
		for key, opportunity := range a.opportunities {
			if !opportunity.window.After(window) {
				delete(a.opportunities, key)
			}
		}
		for id, member := range a.members {
			if !member.active && !member.removed.After(end) {
				delete(a.members, id)
				delete(a.state, id)
			}
		}
	}
}

func (a *Aggregator) Snapshot() *Snapshot {
	a.mu.RLock()
	defer a.mu.RUnlock()
	if a.snapshot == nil {
		return nil
	}
	out := *a.snapshot
	out.Samples = append([]Sample(nil), a.snapshot.Samples...)
	return &out
}

func (a *Aggregator) States() []State {
	a.mu.RLock()
	defer a.mu.RUnlock()
	out := make([]State, 0, len(a.state))
	for _, item := range a.state {
		item.Endpoint.Labels = maps.Clone(item.Endpoint.Labels)
		out = append(out, item)
	}
	return out
}

func (a *Aggregator) detectClockJump(now time.Time) {
	a.mu.Lock()
	wallElapsed := now.UTC().Sub(a.lastWall.UTC())
	monotonicElapsed := now.Sub(a.lastMonotonic)
	delta := wallElapsed - monotonicElapsed
	a.lastWall, a.lastMonotonic = now, now
	if delta > time.Second {
		a.skipBefore = now.UTC().Truncate(time.Minute)
		a.discardBefore(a.skipBefore)
	}
	a.mu.Unlock()
	if delta > time.Second && a.clockJump != nil {
		a.clockJump("forward")
	} else if delta < -time.Second && a.clockJump != nil {
		a.clockJump("backward")
	}
}

func (a *Aggregator) discardBefore(cutoff time.Time) {
	for window := range a.buckets {
		if window.Before(cutoff) {
			delete(a.buckets, window)
		}
	}
	for key, item := range a.opportunities {
		if item.window.Before(cutoff) {
			delete(a.opportunities, key)
		}
	}
	for id, member := range a.members {
		if !member.active && member.removed.Before(cutoff) {
			delete(a.members, id)
			delete(a.state, id)
		}
	}
}
