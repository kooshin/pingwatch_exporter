package probe

import (
	"container/heap"
	"context"
	"time"

	"pingwatch_exporter/internal/model"
)

type pendingProbe struct {
	request      sendRequest
	startedAt    time.Time
	sentAt       time.Time
	deadline     time.Time
	decision     time.Time
	earlyReplies []trackerEvent
	index        int
}

type deadlineHeap []*pendingProbe

func (h deadlineHeap) Len() int           { return len(h) }
func (h deadlineHeap) Less(i, j int) bool { return h[i].decision.Before(h[j].decision) }
func (h deadlineHeap) Swap(i, j int) {
	h[i], h[j] = h[j], h[i]
	h[i].index, h[j].index = i, j
}
func (h *deadlineHeap) Push(v any) {
	item := v.(*pendingProbe)
	item.index = len(*h)
	*h = append(*h, item)
}
func (h *deadlineHeap) Pop() any {
	old := *h
	item := old[len(old)-1]
	item.index = -1
	*h = old[:len(old)-1]
	return item
}

type completion struct {
	outcome   model.Outcome
	completed time.Time
	deadline  time.Time
}

func (e *Engine) runTracker(ctx context.Context) error {
	pending := make(map[uint64]*pendingProbe)
	recent := make(map[uint64]completion)
	deadlines := deadlineHeap{}
	heap.Init(&deadlines)
	timer := time.NewTimer(time.Hour)
	defer timer.Stop()
	cacheTicker := time.NewTicker(200 * time.Millisecond)
	defer cacheTicker.Stop()
	cacheTTL := maxEffectiveTimeout(e.endpoints, e.cfg.Probe.Timeout.Duration) + 400*time.Millisecond
	capacity := e.cfg.Limits.MaxEndpoints * (int((cacheTTL-400*time.Millisecond+time.Second-1)/time.Second) + 2)

	for {
		var timerChannel <-chan time.Time
		if deadlines.Len() > 0 {
			resetTimer(timer, time.Until(deadlines[0].decision))
			timerChannel = timer.C
		}
		select {
		case <-ctx.Done():
			for _, item := range pending {
				e.emitResult(context.Background(), model.ProbeResult{
					Endpoint: item.request.endpoint, ProbeID: item.request.probeID,
					Outcome: model.Canceled, ScheduledAt: item.request.at, SentAt: item.sentAt,
					Deadline: item.deadline,
				})
			}
			e.observer.SetPending(0)
			return nil
		case now := <-timerChannel:
			if e.overloaded.Load() {
				continue
			}
			for deadlines.Len() > 0 && !deadlines[0].decision.After(now) {
				item := heap.Pop(&deadlines).(*pendingProbe)
				current, ok := pending[item.request.probeID]
				if !ok || current != item {
					continue
				}
				delete(pending, item.request.probeID)
				e.emitResult(ctx, model.ProbeResult{
					Endpoint: item.request.endpoint, ProbeID: item.request.probeID,
					Outcome: model.Timeout, ScheduledAt: item.request.at, SentAt: item.sentAt,
					Deadline: item.deadline,
				})
				recent[item.request.probeID] = completion{outcome: model.Timeout, completed: now, deadline: item.deadline}
			}
			evictRecent(recent, now.Add(-cacheTTL), capacity)
			e.observer.SetPending(deadlines.Len())
		case now := <-cacheTicker.C:
			evictRecent(recent, now.Add(-cacheTTL), capacity)
		case event := <-e.events:
			e.observer.SetQueueDepth("tracker", len(e.events))
			switch event.kind {
			case eventSendStarted:
				if _, exists := pending[event.request.probeID]; exists {
					continue
				}
				if _, completed := recent[event.request.probeID]; completed {
					continue
				}
				pending[event.request.probeID] = &pendingProbe{
					request: event.request, startedAt: event.startedAt, index: -1,
				}
			case eventMissing:
				if item, exists := pending[event.request.probeID]; exists {
					if item.index >= 0 {
						heap.Remove(&deadlines, item.index)
					}
					for _, reply := range item.earlyReplies {
						e.observer.Receive(reply.family, "unknown")
					}
					delete(pending, event.request.probeID)
				}
				e.emitResult(ctx, model.ProbeResult{
					Endpoint: event.request.endpoint, ProbeID: event.request.probeID,
					Outcome: model.Missing, Reason: event.reason, ScheduledAt: event.request.at,
				})
			case eventSent:
				if _, completed := recent[event.request.probeID]; completed {
					continue
				}
				item, exists := pending[event.request.probeID]
				if !exists {
					item = &pendingProbe{
						request: event.request, startedAt: event.startedAt, index: -1,
					}
					pending[event.request.probeID] = item
				}
				if item.index >= 0 {
					continue
				}
				item.startedAt = event.startedAt
				item.sentAt = event.sentAt
				item.deadline = event.sentAt.Add(event.request.endpoint.Timeout)
				item.decision = item.deadline.Add(400 * time.Millisecond)
				heap.Push(&deadlines, item)
				earlyReplies := item.earlyReplies
				item.earlyReplies = nil
				for _, reply := range earlyReplies {
					e.handleReply(ctx, reply, pending, recent, &deadlines)
				}
			case eventReply:
				e.handleReply(ctx, event, pending, recent, &deadlines)
			}
			e.observer.SetPending(deadlines.Len())
		}
	}
}

func (e *Engine) handleReply(ctx context.Context, event trackerEvent, pending map[uint64]*pendingProbe, recent map[uint64]completion, deadlines *deadlineHeap) {
	if event.instanceID != e.instanceID {
		e.observer.Receive(event.family, "foreign")
		return
	}
	item, ok := pending[event.probeID]
	if !ok {
		if previous, exists := recent[event.probeID]; exists {
			outcome := "late"
			if previous.outcome == model.Success && !event.receivedAt.After(previous.deadline) {
				outcome = "duplicate"
			}
			e.observer.Receive(event.family, outcome)
		} else {
			e.observer.Receive(event.family, "unknown")
		}
		return
	}
	if item.request.endpoint.Family != event.family || item.request.endpoint.Address != event.source {
		e.observer.Receive(event.family, "foreign")
		return
	}
	if item.index < 0 {
		item.earlyReplies = append(item.earlyReplies, event)
		return
	}
	if event.receivedAt.After(item.deadline) {
		e.observer.Receive(event.family, "late")
		return
	}
	delete(pending, event.probeID)
	heap.Remove(deadlines, item.index)
	e.observer.Receive(event.family, "matched")
	rtt := event.receivedAt.Sub(item.startedAt)
	if rtt < 0 {
		rtt = 0
	}
	e.emitResult(ctx, model.ProbeResult{
		Endpoint: item.request.endpoint, ProbeID: event.probeID, Outcome: model.Success,
		ScheduledAt: item.request.at, SentAt: item.sentAt, Deadline: item.deadline, RTT: rtt,
	})
	recent[event.probeID] = completion{outcome: model.Success, completed: event.receivedAt, deadline: item.deadline}
}

func maxEffectiveTimeout(endpoints []model.Endpoint, fallback time.Duration) time.Duration {
	out := fallback
	for _, endpoint := range endpoints {
		if endpoint.Timeout > out {
			out = endpoint.Timeout
		}
	}
	return out
}

func evictRecent(recent map[uint64]completion, before time.Time, capacity int) {
	for id, item := range recent {
		if item.completed.Before(before) {
			delete(recent, id)
		}
	}
	for len(recent) > capacity {
		var oldestID uint64
		var oldest time.Time
		for id, item := range recent {
			if oldest.IsZero() || item.completed.Before(oldest) {
				oldestID, oldest = id, item.completed
			}
		}
		delete(recent, oldestID)
	}
}
