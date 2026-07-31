package probe

import (
	"context"
	"crypto/rand"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"net"
	"net/netip"
	"os"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"golang.org/x/net/icmp"
	"golang.org/x/net/ipv4"
	"golang.org/x/net/ipv6"
	"golang.org/x/sync/errgroup"

	"pingwatch_exporter/internal/config"
	"pingwatch_exporter/internal/model"
)

type Observer interface {
	SetReady(bool)
	SetPending(int)
	ResetSockets()
	SetSocket(model.Family, string, netip.Addr, bool)
	ObserveLag(time.Duration)
	SchedulerMiss(string)
	SendError(model.Family, string)
	Receive(model.Family, string)
	FatalOverload(string)
	SetQueueDepth(string, int)
}

type nopObserver struct{}

func (nopObserver) SetReady(bool)                                    {}
func (nopObserver) SetPending(int)                                   {}
func (nopObserver) ResetSockets()                                    {}
func (nopObserver) SetSocket(model.Family, string, netip.Addr, bool) {}
func (nopObserver) ObserveLag(time.Duration)                         {}
func (nopObserver) SchedulerMiss(string)                             {}
func (nopObserver) SendError(model.Family, string)                   {}
func (nopObserver) Receive(model.Family, string)                     {}
func (nopObserver) FatalOverload(string)                             {}
func (nopObserver) SetQueueDepth(string, int)                        {}

func CheckSockets(cfg config.Config, endpoints []model.Endpoint) error {
	specs := map[string]socketSpec{}
	v4 := configuredSocketSpec(cfg, model.IPv4)
	specs[v4.key()] = v4
	if cfg.ICMP.IPv6Enabled {
		v6 := configuredSocketSpec(cfg, model.IPv6)
		specs[v6.key()] = v6
	}
	for _, endpoint := range endpoints {
		spec := socketSpec{Family: endpoint.Family, Interface: endpoint.Interface, Source: endpoint.Source}
		specs[spec.key()] = spec
	}
	for _, spec := range specs {
		conn, err := openSocket(context.Background(), spec)
		if err != nil {
			return err
		}
		_ = conn.Close()
	}
	return nil
}

type Engine struct {
	generation uint64
	cfg        config.Config
	endpoints  []model.Endpoint
	results    chan<- model.ProbeResult
	observer   Observer
	instanceID uint64
	nextID     *atomic.Uint64
	overloaded atomic.Bool
	sockets    map[string]*socketWorker
	events     chan trackerEvent
	fatal      chan error
	closeOnce  sync.Once
}

type ProcessIdentity struct {
	instanceID uint64
	nextID     atomic.Uint64
}

func NewProcessIdentity() (*ProcessIdentity, error) {
	return newProcessIdentity(rand.Reader)
}

func newProcessIdentity(reader io.Reader) (*ProcessIdentity, error) {
	var random [8]byte
	for {
		if _, err := io.ReadFull(reader, random[:]); err != nil {
			return nil, fmt.Errorf("generate process instance ID: %w", err)
		}
		instanceID := binary.BigEndian.Uint64(random[:])
		if instanceID != 0 {
			return &ProcessIdentity{instanceID: instanceID}, nil
		}
	}
}

type socketWorker struct {
	spec socketSpec
	conn net.PacketConn
	send chan sendRequest
}

type sendRequest struct {
	endpoint model.Endpoint
	probeID  uint64
	at       time.Time
}

type eventKind uint8

const (
	eventSendStarted eventKind = iota
	eventSent
	eventMissing
	eventReply
)

type trackerEvent struct {
	kind       eventKind
	request    sendRequest
	startedAt  time.Time
	sentAt     time.Time
	receivedAt time.Time
	source     netip.Addr
	family     model.Family
	instanceID uint64
	probeID    uint64
	reason     string
}

func New(cfg config.Config, endpoints []model.Endpoint, results chan<- model.ProbeResult, observer Observer) (*Engine, error) {
	identity, err := NewProcessIdentity()
	if err != nil {
		return nil, err
	}
	return NewGenerationWithIdentity(cfg, endpoints, results, observer, 1, identity)
}

func NewGeneration(cfg config.Config, endpoints []model.Endpoint, results chan<- model.ProbeResult, observer Observer, generation uint64) (*Engine, error) {
	identity, err := NewProcessIdentity()
	if err != nil {
		return nil, err
	}
	return NewGenerationWithIdentity(cfg, endpoints, results, observer, generation, identity)
}

func NewGenerationWithIdentity(cfg config.Config, endpoints []model.Endpoint, results chan<- model.ProbeResult, observer Observer, generation uint64, identity *ProcessIdentity) (*Engine, error) {
	if observer == nil {
		observer = nopObserver{}
	}
	if identity == nil || identity.instanceID == 0 {
		return nil, errors.New("process identity is required")
	}
	e := &Engine{
		generation: generation, cfg: cfg, endpoints: append([]model.Endpoint(nil), endpoints...), results: results,
		observer: observer, instanceID: identity.instanceID, nextID: &identity.nextID,
		sockets: make(map[string]*socketWorker),
		events:  make(chan trackerEvent, cfg.Tracker.EventQueueSize),
		fatal:   make(chan error, 1),
	}
	if err := e.openRequiredSockets(); err != nil {
		e.Close()
		return nil, err
	}
	return e, nil
}

func (e *Engine) openRequiredSockets() error {
	specs := map[string]socketSpec{}
	defaultV4 := configuredSocketSpec(e.cfg, model.IPv4)
	specs[defaultV4.key()] = defaultV4
	if e.cfg.ICMP.IPv6Enabled {
		defaultV6 := configuredSocketSpec(e.cfg, model.IPv6)
		specs[defaultV6.key()] = defaultV6
	}
	for _, endpoint := range e.endpoints {
		spec := socketSpec{Family: endpoint.Family, Interface: endpoint.Interface, Source: endpoint.Source}
		specs[spec.key()] = spec
	}
	for key, spec := range specs {
		conn, err := openSocket(context.Background(), spec)
		if err != nil {
			return err
		}
		e.sockets[key] = &socketWorker{
			spec: spec, conn: conn, send: make(chan sendRequest, e.cfg.Scheduler.SendQueueSize),
		}
		e.observer.SetSocket(spec.Family, spec.Interface, spec.Source, true)
	}
	return nil
}

// AttachObserver publishes the already-created socket set only after a
// candidate engine has been completely prepared. This keeps a failed reload
// from changing health metrics owned by the active generation.
func (e *Engine) AttachObserver(observer Observer) {
	if observer == nil {
		observer = nopObserver{}
	}
	e.observer = observer
}

func (e *Engine) PublishSockets() {
	e.observer.ResetSockets()
	for _, worker := range e.sockets {
		e.observer.SetSocket(worker.spec.Family, worker.spec.Interface, worker.spec.Source, true)
	}
}

func (e *Engine) Run(ctx context.Context) error {
	group, groupCtx := errgroup.WithContext(ctx)
	group.Go(func() error { return e.runScheduler(groupCtx) })
	group.Go(func() error { return e.runTracker(groupCtx) })
	for _, worker := range e.sockets {
		worker := worker
		group.Go(func() error { return e.runSender(groupCtx, worker) })
		group.Go(func() error { return e.runReceiver(groupCtx, worker) })
	}
	group.Go(func() error {
		select {
		case <-groupCtx.Done():
			return nil
		case err := <-e.fatal:
			return err
		}
	})
	e.observer.SetReady(true)
	err := group.Wait()
	if err != nil && !errors.Is(err, context.Canceled) && !errors.Is(err, context.DeadlineExceeded) {
		e.observer.SetReady(false)
	}
	e.Close()
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return nil
	}
	return err
}

func (e *Engine) runScheduler(ctx context.Context) error {
	const interval = time.Second
	lastSample := sampleClock()
	schedule := newSchedule(e.endpoints, interval, lastSample)
	timer := time.NewTimer(time.Hour)
	defer timer.Stop()
	for schedule.Len() > 0 {
		next := schedule[0].next
		resetTimer(timer, time.Until(next))
		select {
		case <-ctx.Done():
			return nil
		case <-timer.C:
		}
		current := sampleClock()
		if schedulerClockJumped(lastSample, current, time.Second) {
			schedule = newSchedule(e.endpoints, interval, current)
			lastSample = current
			continue
		}
		lastSample = current
		drainDue(&schedule, current.monotonic, interval, e.cfg.Scheduler.MaxSendLag.Duration, func(endpoint model.Endpoint, scheduledAt time.Time, stale bool) {
			id := e.nextID.Add(1)
			e.emitResult(ctx, model.ProbeResult{
				Endpoint: endpoint, ProbeID: id, Outcome: model.Scheduled, ScheduledAt: scheduledAt,
			})
			if stale {
				e.observer.SchedulerMiss("send_lag")
				e.emitResult(ctx, model.ProbeResult{
					Endpoint: endpoint, ProbeID: id, Outcome: model.Missing,
					Reason: "send_lag", ScheduledAt: scheduledAt,
				})
				return
			}
			request := sendRequest{endpoint: endpoint, probeID: id, at: scheduledAt}
			worker := e.sockets[endpoint.SocketKey()]
			select {
			case worker.send <- request:
			default:
				e.observer.SchedulerMiss("queue_full")
				e.emitResult(ctx, model.ProbeResult{
					Endpoint: endpoint, ProbeID: id, Outcome: model.Missing,
					Reason: "queue_full", ScheduledAt: scheduledAt,
				})
			}
		})
	}
	<-ctx.Done()
	return nil
}

func (e *Engine) runSender(ctx context.Context, worker *socketWorker) error {
	for {
		select {
		case <-ctx.Done():
			return nil
		case request := <-worker.send:
			now := time.Now()
			if sendWindowExpired(request.at, now, e.cfg.Scheduler.MaxSendLag.Duration) {
				e.observer.ObserveLag(sendLag(request.at, now))
				e.observer.SchedulerMiss("send_lag")
				if !e.enqueueEvent(trackerEvent{kind: eventMissing, request: request, reason: "send_lag"}) {
					return nil
				}
				continue
			}
			payload, err := encodePayload(request.endpoint.PayloadSize, e.instanceID, request.probeID)
			if err != nil {
				return err
			}
			var messageType icmp.Type = ipv4.ICMPTypeEcho
			protocol := 1
			if request.endpoint.Family == model.IPv6 {
				messageType = ipv6.ICMPTypeEchoRequest
				protocol = 58
			}
			message := icmp.Message{
				Type: messageType, Code: 0,
				Body: &icmp.Echo{ID: os.Getpid() & 0xffff, Seq: int(request.probeID & 0xffff), Data: payload},
			}
			wire, err := message.Marshal(nil)
			if err != nil {
				return fmt.Errorf("marshal ICMP%d: %w", protocol, err)
			}
			sendDeadline := request.at.Add(e.cfg.Scheduler.MaxSendLag.Duration)
			_ = worker.conn.SetWriteDeadline(sendDeadline)
			provisionalStartedAt := time.Now()
			if !e.enqueueEvent(trackerEvent{
				kind: eventSendStarted, request: request, startedAt: provisionalStartedAt,
			}) {
				return nil
			}
			sendStartedAt := time.Now()
			e.observer.ObserveLag(sendLag(request.at, sendStartedAt))
			if sendWindowExpired(request.at, sendStartedAt, e.cfg.Scheduler.MaxSendLag.Duration) {
				e.observer.SchedulerMiss("send_lag")
				if !e.enqueueEvent(trackerEvent{kind: eventMissing, request: request, reason: "send_lag"}) {
					return nil
				}
				continue
			}
			_, err = worker.conn.WriteTo(wire, destination(request.endpoint.Address))
			if err != nil {
				e.observer.SendError(request.endpoint.Family, sendErrorReason(err))
				if !e.enqueueEvent(trackerEvent{kind: eventMissing, request: request, reason: "send_error"}) {
					return nil
				}
				continue
			}
			if !e.enqueueEvent(trackerEvent{
				kind: eventSent, request: request, startedAt: sendStartedAt, sentAt: time.Now(),
			}) {
				return nil
			}
		}
	}
}

func sendLag(scheduledAt, now time.Time) time.Duration {
	lag := now.Sub(scheduledAt)
	if lag < 0 {
		return 0
	}
	return lag
}

func sendWindowExpired(scheduledAt, now time.Time, maxSendLag time.Duration) bool {
	return sendLag(scheduledAt, now) > maxSendLag
}

func (e *Engine) runReceiver(ctx context.Context, worker *socketWorker) error {
	buffer := make([]byte, 2048)
	protocol := 1
	if worker.spec.Family == model.IPv6 {
		protocol = 58
	}
	for {
		_ = worker.conn.SetReadDeadline(time.Now().Add(time.Second))
		n, source, err := worker.conn.ReadFrom(buffer)
		receivedAt := time.Now()
		if err != nil {
			var netErr net.Error
			if errors.As(err, &netErr) && netErr.Timeout() {
				select {
				case <-ctx.Done():
					return nil
				default:
					continue
				}
			}
			if ctx.Err() != nil || errors.Is(err, net.ErrClosed) {
				return nil
			}
			e.observer.SetSocket(worker.spec.Family, worker.spec.Interface, worker.spec.Source, false)
			return fmt.Errorf("receive on %s socket: %w", worker.spec.Family, err)
		}
		message, err := icmp.ParseMessage(protocol, buffer[:n])
		if err != nil {
			e.observer.Receive(worker.spec.Family, "malformed")
			continue
		}
		var replyType icmp.Type = ipv4.ICMPTypeEchoReply
		if worker.spec.Family == model.IPv6 {
			replyType = ipv6.ICMPTypeEchoReply
		}
		if message.Type != replyType {
			e.observer.Receive(worker.spec.Family, "icmp_error")
			continue
		}
		echo, ok := message.Body.(*icmp.Echo)
		if !ok {
			e.observer.Receive(worker.spec.Family, "malformed")
			continue
		}
		instanceID, probeID, ok := decodePayload(echo.Data)
		if !ok {
			e.observer.Receive(worker.spec.Family, "malformed")
			continue
		}
		sourceAddress, ok := addressFromNet(source)
		if !ok {
			e.observer.Receive(worker.spec.Family, "foreign")
			continue
		}
		if !e.enqueueEvent(trackerEvent{
			kind: eventReply, receivedAt: receivedAt, source: sourceAddress,
			family: worker.spec.Family, instanceID: instanceID, probeID: probeID,
		}) {
			return nil
		}
	}
}

func (e *Engine) enqueueEvent(event trackerEvent) bool {
	select {
	case e.events <- event:
		e.observer.SetQueueDepth("tracker", len(e.events))
		return true
	default:
		e.overloaded.Store(true)
		e.observer.SetReady(false)
		e.observer.FatalOverload("tracker_queue_full")
		select {
		case e.fatal <- errors.New("tracker event queue is full"):
		default:
		}
		return false
	}
}

func (e *Engine) emitResult(ctx context.Context, result model.ProbeResult) {
	result.Generation = e.generation
	select {
	case e.results <- result:
		e.observer.SetQueueDepth("result", len(e.results))
		return
	case <-ctx.Done():
		return
	default:
		e.overloaded.Store(true)
		e.observer.SetReady(false)
		e.observer.FatalOverload("result_queue_full")
		select {
		case e.fatal <- errors.New("aggregator result queue is full"):
		default:
		}
	}
}

func (e *Engine) Close() {
	e.closeOnce.Do(func() {
		for _, worker := range e.sockets {
			_ = worker.conn.Close()
		}
	})
}

func resetTimer(timer *time.Timer, duration time.Duration) {
	if duration < 0 {
		duration = 0
	}
	if !timer.Stop() {
		select {
		case <-timer.C:
		default:
		}
	}
	timer.Reset(duration)
}

func addressFromNet(address net.Addr) (netip.Addr, bool) {
	switch value := address.(type) {
	case *net.UDPAddr:
		parsed, ok := netip.AddrFromSlice(value.IP)
		return parsed.Unmap(), ok
	case *net.IPAddr:
		parsed, ok := netip.AddrFromSlice(value.IP)
		return parsed.Unmap(), ok
	default:
		return netip.Addr{}, false
	}
}

func sendErrorReason(err error) string {
	var netErr net.Error
	switch {
	case errors.As(err, &netErr) && netErr.Timeout():
		return "write_timeout"
	case errors.Is(err, syscall.ENETUNREACH), errors.Is(err, syscall.EHOSTUNREACH):
		return "network_unreachable"
	case errors.Is(err, syscall.EPERM), errors.Is(err, syscall.EACCES):
		return "permission"
	case errors.Is(err, syscall.EINVAL):
		return "invalid_argument"
	case errors.Is(err, net.ErrClosed):
		return "closed"
	default:
		return "other"
	}
}

func configuredSocketSpec(cfg config.Config, family model.Family) socketSpec {
	spec := socketSpec{Family: family, Interface: cfg.Source.Interface}
	source := cfg.Source.IPv4
	if family == model.IPv6 {
		source = cfg.Source.IPv6
	}
	if source != "" {
		spec.Source = netip.MustParseAddr(source)
	}
	return spec
}
