package probe

import (
	"container/heap"
	"hash/fnv"
	"time"

	"pingwatch_exporter/internal/model"
)

func Phase(key string, interval time.Duration) time.Duration {
	h := fnv.New64a()
	_, _ = h.Write([]byte(key))
	return time.Duration(h.Sum64() % uint64(interval))
}

type scheduleItem struct {
	endpoint model.Endpoint
	next     time.Time
	index    int
}

type scheduleHeap []*scheduleItem

func (h scheduleHeap) Len() int           { return len(h) }
func (h scheduleHeap) Less(i, j int) bool { return h[i].next.Before(h[j].next) }
func (h scheduleHeap) Swap(i, j int) {
	h[i], h[j] = h[j], h[i]
	h[i].index, h[j].index = i, j
}
func (h *scheduleHeap) Push(v any) {
	item := v.(*scheduleItem)
	item.index = len(*h)
	*h = append(*h, item)
}
func (h *scheduleHeap) Pop() any {
	old := *h
	item := old[len(old)-1]
	item.index = -1
	*h = old[:len(old)-1]
	return item
}

type clockSample struct {
	monotonic time.Time
	wall      time.Time
}

func sampleClock() clockSample {
	now := time.Now()
	return clockSample{
		monotonic: now,
		wall:      time.Unix(0, now.UnixNano()).UTC(),
	}
}

func newSchedule(endpoints []model.Endpoint, interval time.Duration, now clockSample) scheduleHeap {
	boundary := now.wall.Truncate(interval).Add(interval)
	out := make(scheduleHeap, 0, len(endpoints))
	for _, endpoint := range endpoints {
		wallDeadline := boundary.Add(Phase(endpoint.PhaseKey, interval))
		out = append(out, &scheduleItem{
			endpoint: endpoint,
			next:     now.monotonic.Add(wallDeadline.Sub(now.wall)),
		})
	}
	heap.Init(&out)
	return out
}

func schedulerClockJumped(previous, current clockSample, threshold time.Duration) bool {
	wallElapsed := current.wall.Sub(previous.wall)
	monotonicElapsed := current.monotonic.Sub(previous.monotonic)
	difference := wallElapsed - monotonicElapsed
	if difference < 0 {
		difference = -difference
	}
	return difference > threshold
}

func drainDue(
	schedule *scheduleHeap,
	now time.Time,
	interval time.Duration,
	maxSendLag time.Duration,
	visit func(model.Endpoint, time.Time, bool),
) {
	for schedule.Len() > 0 && !(*schedule)[0].next.After(now) {
		item := heap.Pop(schedule).(*scheduleItem)
		for !item.next.After(now) {
			scheduledAt := item.next
			visit(item.endpoint, scheduledAt, now.Sub(scheduledAt) > maxSendLag)
			item.next = item.next.Add(interval)
		}
		heap.Push(schedule, item)
	}
}
