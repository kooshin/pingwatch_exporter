package app

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math/rand/v2"
	"net/http"
	"net/netip"
	"os"
	"os/signal"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	"golang.org/x/sync/errgroup"

	"pingwatch_exporter/internal/aggregate"
	"pingwatch_exporter/internal/config"
	"pingwatch_exporter/internal/metrics"
	"pingwatch_exporter/internal/model"
	"pingwatch_exporter/internal/probe"
)

type Application struct {
	configPath string
	logger     *slog.Logger
	version    string
	revision   string
	healthy    atomic.Bool
}

func New(configPath string, logger *slog.Logger, version, revision string) *Application {
	return &Application{configPath: configPath, logger: logger, version: version, revision: revision}
}

func (a *Application) Run(ctx context.Context) error {
	runtimeConfig, err := config.Load(ctx, a.configPath, config.Options{Resolve: true, CheckEnvironment: true})
	if err != nil {
		return fmt.Errorf("initial configuration: %w", err)
	}
	for index := range runtimeConfig.Endpoints {
		runtimeConfig.Endpoints[index].Generation = 1
	}
	results := make(chan model.ProbeResult, runtimeConfig.Config.Tracker.EventQueueSize)
	var metricSet *metrics.Metrics
	aggregator := aggregate.NewWithSendLag(runtimeConfig.Endpoints, runtimeConfig.Config.Scheduler.MaxSendLag.Duration, func(direction string) {
		if metricSet != nil {
			metricSet.ClockJump(direction)
		}
	})
	registry := prometheus.NewRegistry()
	metricSet = metrics.New(registry, aggregator, a.version, a.revision)
	metricSet.SetRuntime(runtimeConfig)
	recordDNSResults(metricSet, runtimeConfig)
	a.healthy.Store(true)

	group, groupCtx := errgroup.WithContext(ctx)
	group.Go(func() error { return aggregator.Run(groupCtx, results) })

	identity, err := probe.NewProcessIdentity()
	if err != nil {
		return err
	}
	manager := newEngineManager(metricSet, results, a.logger, identity)
	if err := manager.Activate(groupCtx, runtimeConfig); err != nil {
		return fmt.Errorf("start probe engine: %w", err)
	}
	defer manager.Close()

	server := newHTTPServer(runtimeConfig.Config, registry, &a.healthy, metricSet.IsReady)
	group.Go(func() error {
		err := server.ListenAndServe()
		if errors.Is(err, http.ErrServerClosed) {
			return nil
		}
		return err
	})
	group.Go(func() error {
		<-groupCtx.Done()
		shutdownCtx, cancel := context.WithTimeout(context.Background(), runtimeConfig.Config.Server.ShutdownTimeout.Duration)
		defer cancel()
		return server.Shutdown(shutdownCtx)
	})
	group.Go(func() error {
		return a.reloadLoop(groupCtx, runtimeConfig, manager, aggregator, metricSet)
	})
	group.Go(func() error {
		select {
		case <-groupCtx.Done():
			return nil
		case err := <-manager.Errors():
			return err
		}
	})

	a.logger.Info("pingwatch exporter started",
		"listen", runtimeConfig.Config.Server.Listen,
		"targets", runtimeConfig.Rows.Enabled,
		"endpoints", len(runtimeConfig.Endpoints),
		"ipv6_enabled", runtimeConfig.Config.ICMP.IPv6Enabled)
	err = group.Wait()
	a.healthy.Store(false)
	metricSet.SetReady(false)
	return err
}

func (a *Application) reloadLoop(ctx context.Context, active *config.Runtime, manager *engineManager, aggregator *aggregate.Aggregator, metricSet *metrics.Metrics) error {
	poll := time.NewTicker(active.Config.Reload.Interval.Duration)
	dns := time.NewTicker(jitterDuration(active.Config.DNS.Refresh.Duration, active.Config.DNS.Jitter))
	hup := make(chan os.Signal, 1)
	signal.Notify(hup, syscall.SIGHUP)
	defer poll.Stop()
	defer dns.Stop()
	defer signal.Stop(hup)
	current := active
	lastGoodDNS := make(map[string]time.Time)
	nextDNS := make(map[string]time.Time)
	initialNow := time.Now()
	for _, endpoint := range active.Endpoints {
		if isFQDN(endpoint.Target) {
			key := targetKey(endpoint.Group, endpoint.Target)
			lastGoodDNS[key] = initialNow
			nextDNS[key] = initialNow.Add(jitterDuration(active.Config.DNS.Refresh.Duration, active.Config.DNS.Jitter))
		}
	}
	for key := range active.UnresolvedTargets {
		nextDNS[key] = initialNow.Add(jitterDuration(active.Config.DNS.Retry.Duration, active.Config.DNS.Jitter))
	}
	resetDNSTicker(dns, nextDNS, initialNow)
	for {
		select {
		case <-ctx.Done():
			return nil
		case <-poll.C:
			current = a.tryReload(ctx, current, manager, aggregator, metricSet)
			poll.Reset(current.Config.Reload.Interval.Duration)
			syncLastGoodDNS(lastGoodDNS, current, time.Now())
			syncDNSTargets(nextDNS, current, time.Now())
			resetDNSTicker(dns, nextDNS, time.Now())
		case <-hup:
			current = a.tryReload(ctx, current, manager, aggregator, metricSet)
			poll.Reset(current.Config.Reload.Interval.Duration)
			syncLastGoodDNS(lastGoodDNS, current, time.Now())
			syncDNSTargets(nextDNS, current, time.Now())
			resetDNSTicker(dns, nextDNS, time.Now())
		case <-dns.C:
			now := time.Now()
			due := dueDNSTargets(nextDNS, now)
			if len(due) == 0 {
				resetDNSTicker(dns, nextDNS, now)
				continue
			}
			resolved, err := config.Load(ctx, a.configPath, config.Options{
				Resolve: true, CheckEnvironment: true, ResolveOnly: due,
			})
			if err != nil {
				metricSet.DNS.WithLabelValues("error").Inc()
				a.logger.Warn("DNS refresh failed", "error", err)
				for key := range due {
					nextDNS[key] = now.Add(jitterDuration(current.Config.DNS.Retry.Duration, current.Config.DNS.Jitter))
				}
				resetDNSTicker(dns, nextDNS, now)
				continue
			}
			recordDNSResults(metricSet, resolved)
			for key := range due {
				if _, failed := resolved.UnresolvedTargets[key]; failed {
					nextDNS[key] = now.Add(jitterDuration(current.Config.DNS.Retry.Duration, current.Config.DNS.Jitter))
				} else {
					nextDNS[key] = now.Add(jitterDuration(current.Config.DNS.Refresh.Duration, current.Config.DNS.Jitter))
					lastGoodDNS[key] = now
				}
			}
			for key := range resolved.UnresolvedTargets {
				lastGood, ok := lastGoodDNS[key]
				if !ok || now.Sub(lastGood) > current.Config.DNS.Stale.Duration {
					continue
				}
				for _, endpoint := range current.Endpoints {
					if targetKey(endpoint.Group, endpoint.Target) == key {
						resolved.Endpoints = append(resolved.Endpoints, endpoint)
					}
				}
				group := strings.SplitN(key, "\x00", 2)[0]
				if resolved.Unresolved[group] > 0 {
					resolved.Unresolved[group]--
				}
			}
			if len(resolved.Endpoints) > resolved.Config.Limits.MaxEndpoints {
				metricSet.DNS.WithLabelValues("error").Inc()
				metricSet.DNSRejected.WithLabelValues("max_endpoints").Inc()
				a.logger.Warn("DNS refresh rejected because retained endpoints exceed limit")
				for key := range due {
					nextDNS[key] = now.Add(jitterDuration(current.Config.DNS.Retry.Duration, current.Config.DNS.Jitter))
				}
				resetDNSTicker(dns, nextDNS, now)
				continue
			}
			model.SortEndpoints(resolved.Endpoints)
			if runtimeFingerprint(resolved) == runtimeFingerprint(current) {
				resetDNSTicker(dns, nextDNS, now)
				continue
			}
			if err := manager.Activate(ctx, resolved); err != nil {
				metricSet.DNS.WithLabelValues("error").Inc()
				metricSet.DNSRejected.WithLabelValues("activation").Inc()
				a.logger.Warn("DNS endpoint activation failed", "error", err)
				for key := range due {
					nextDNS[key] = now.Add(jitterDuration(current.Config.DNS.Retry.Duration, current.Config.DNS.Jitter))
				}
				resetDNSTicker(dns, nextDNS, now)
				continue
			}
			aggregator.ReplaceEndpoints(resolved.Endpoints, time.Now().UTC())
			metricSet.SetRuntime(resolved)
			current = resolved
			resetDNSTicker(dns, nextDNS, now)
			a.logger.Info("DNS endpoints refreshed", "endpoints", len(resolved.Endpoints))
		}
	}
}

func (a *Application) tryReload(ctx context.Context, current *config.Runtime, manager *engineManager, aggregator *aggregate.Aggregator, metricSet *metrics.Metrics) *config.Runtime {
	candidate, err := config.Load(ctx, a.configPath, config.Options{Resolve: false})
	if err != nil {
		metricSet.ReloadOK.Set(0)
		metricSet.ReloadFailures.Inc()
		metricSet.ReloadFailureAt.SetToCurrentTime()
		metricSet.Reloads.WithLabelValues("failure").Inc()
		a.logger.Error("configuration reload validation failed", "error", err)
		return current
	}
	if candidate.Hash == current.Hash {
		metricSet.Reloads.WithLabelValues("noop").Inc()
		return current
	}
	if candidate.Config.Server != current.Config.Server {
		metricSet.ReloadOK.Set(0)
		metricSet.ReloadFailures.Inc()
		metricSet.ReloadFailureAt.SetToCurrentTime()
		metricSet.Reloads.WithLabelValues("failure").Inc()
		a.logger.Error("configuration reload rejected", "reason", "server settings require process restart")
		return current
	}
	resolved, err := config.Load(ctx, a.configPath, config.Options{Resolve: true, CheckEnvironment: true})
	if err != nil {
		metricSet.ReloadOK.Set(0)
		metricSet.ReloadFailures.Inc()
		metricSet.ReloadFailureAt.SetToCurrentTime()
		metricSet.Reloads.WithLabelValues("failure").Inc()
		a.logger.Error("configuration reload failed", "error", err)
		return current
	}
	if err := manager.Activate(ctx, resolved); err != nil {
		metricSet.ReloadOK.Set(0)
		metricSet.ReloadFailures.Inc()
		metricSet.ReloadFailureAt.SetToCurrentTime()
		metricSet.Reloads.WithLabelValues("failure").Inc()
		a.logger.Error("configuration reload socket activation failed", "error", err)
		return current
	}
	aggregator.ReplaceEndpoints(resolved.Endpoints, time.Now().UTC())
	metricSet.SetRuntime(resolved)
	metricSet.ConfigGeneration.Inc()
	metricSet.ConfigReloadTime.SetToCurrentTime()
	metricSet.ReloadOK.Set(1)
	metricSet.ReloadFailures.Set(0)
	metricSet.Reloads.WithLabelValues("success").Inc()
	a.logger.Info("configuration reloaded", "endpoints", len(resolved.Endpoints))
	return resolved
}

type engineManager struct {
	lifecycleMu         sync.Mutex
	mu                  sync.Mutex
	observer            *metrics.Metrics
	results             chan<- model.ProbeResult
	logger              *slog.Logger
	cancel              context.CancelFunc
	engine              *probe.Engine
	done                <-chan struct{}
	errors              chan error
	generation          uint64
	endpointGenerations map[string]uint64
	identity            *probe.ProcessIdentity
}

func newEngineManager(observer *metrics.Metrics, results chan<- model.ProbeResult, logger *slog.Logger, identity *probe.ProcessIdentity) *engineManager {
	return &engineManager{
		observer: observer, results: results, logger: logger, errors: make(chan error, 1),
		endpointGenerations: make(map[string]uint64), identity: identity,
	}
}

func (m *engineManager) Activate(parent context.Context, runtimeConfig *config.Runtime) error {
	m.lifecycleMu.Lock()
	defer m.lifecycleMu.Unlock()

	m.mu.Lock()
	generation := m.generation + 1
	nextEndpointGenerations := make(map[string]uint64, len(runtimeConfig.Endpoints))
	for index := range runtimeConfig.Endpoints {
		id := runtimeConfig.Endpoints[index].ID
		endpointGeneration := generation
		if prior, exists := m.endpointGenerations[id]; exists {
			endpointGeneration = prior
		}
		runtimeConfig.Endpoints[index].Generation = endpointGeneration
		nextEndpointGenerations[id] = endpointGeneration
	}
	m.mu.Unlock()
	next, err := probe.NewGenerationWithIdentity(runtimeConfig.Config, runtimeConfig.Endpoints, m.results, nil, generation, m.identity)
	if err != nil {
		return err
	}
	if err := parent.Err(); err != nil {
		next.Close()
		return err
	}

	m.mu.Lock()
	oldCancel, oldEngine, oldDone := m.cancel, m.engine, m.done
	m.cancel, m.engine, m.done = nil, nil, nil
	m.mu.Unlock()
	if oldEngine != nil {
		m.observer.SetReady(false)
	}
	if oldCancel != nil {
		oldCancel()
	}
	if oldEngine != nil {
		oldEngine.Close()
	}
	if oldDone != nil {
		<-oldDone
	}
	if err := parent.Err(); err != nil {
		next.Close()
		return err
	}

	next.AttachObserver(m.observer)
	ctx, cancel := context.WithCancel(parent)
	done := make(chan struct{})
	m.mu.Lock()
	m.cancel, m.engine, m.done = cancel, next, done
	m.endpointGenerations = nextEndpointGenerations
	m.generation = generation
	m.mu.Unlock()
	go func() {
		defer close(done)
		if err := next.Run(ctx); err != nil {
			select {
			case m.errors <- err:
			default:
			}
		}
	}()
	next.PublishSockets()
	return nil
}

func (m *engineManager) Close() {
	m.lifecycleMu.Lock()
	defer m.lifecycleMu.Unlock()
	m.mu.Lock()
	cancel, engine, done := m.cancel, m.engine, m.done
	m.cancel, m.engine, m.done = nil, nil, nil
	m.mu.Unlock()
	if cancel != nil {
		cancel()
	}
	if engine != nil {
		engine.Close()
	}
	if done != nil {
		<-done
	}
}

func (m *engineManager) Errors() <-chan error { return m.errors }

func newHTTPServer(cfg config.Config, registry *prometheus.Registry, healthy *atomic.Bool, ready func() bool) *http.Server {
	semaphore := make(chan struct{}, cfg.Server.MaxConcurrentScrape)
	metricsHandler := promhttp.HandlerFor(registry, promhttp.HandlerOpts{EnableOpenMetrics: true})
	mux := http.NewServeMux()
	mux.Handle("/metrics", http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		select {
		case semaphore <- struct{}{}:
			defer func() { <-semaphore }()
			metricsHandler.ServeHTTP(writer, request)
		default:
			http.Error(writer, "too many concurrent scrapes", http.StatusServiceUnavailable)
		}
	}))
	mux.HandleFunc("/healthz", func(writer http.ResponseWriter, _ *http.Request) {
		if !healthy.Load() {
			http.Error(writer, "unhealthy", http.StatusServiceUnavailable)
			return
		}
		_, _ = writer.Write([]byte("ok\n"))
	})
	mux.HandleFunc("/readyz", func(writer http.ResponseWriter, _ *http.Request) {
		if !ready() {
			http.Error(writer, "not ready", http.StatusServiceUnavailable)
			return
		}
		_, _ = writer.Write([]byte("ready\n"))
	})
	return &http.Server{
		Addr: cfg.Server.Listen, Handler: mux,
		ReadHeaderTimeout: cfg.Server.ReadHeaderTimeout.Duration,
		WriteTimeout:      cfg.Server.WriteTimeout.Duration,
		IdleTimeout:       cfg.Server.IdleTimeout.Duration,
	}
}

func runtimeFingerprint(runtimeConfig *config.Runtime) string {
	ids := make([]string, 0, len(runtimeConfig.Endpoints))
	for _, endpoint := range runtimeConfig.Endpoints {
		ids = append(ids, endpoint.ID)
	}
	sort.Strings(ids)
	return runtimeConfig.Hash + "\x00" + strings.Join(ids, "\x00")
}

func maximumTimeout(endpoints []model.Endpoint, fallback time.Duration) time.Duration {
	out := fallback
	for _, endpoint := range endpoints {
		if endpoint.Timeout > out {
			out = endpoint.Timeout
		}
	}
	return out
}

func targetKey(group, target string) string { return group + "\x00" + target }

func recordDNSResults(metricSet *metrics.Metrics, runtimeConfig *config.Runtime) {
	for result, count := range runtimeConfig.DNSResults {
		metricSet.DNS.WithLabelValues(result).Add(float64(count))
	}
}

func jitterDuration(base time.Duration, percent string) time.Duration {
	value, err := strconv.ParseFloat(strings.TrimSuffix(percent, "%"), 64)
	if err != nil || value <= 0 {
		return base
	}
	factor := 1 + ((rand.Float64()*2 - 1) * value / 100)
	return time.Duration(float64(base) * factor)
}

func dueDNSTargets(next map[string]time.Time, now time.Time) map[string]struct{} {
	due := make(map[string]struct{})
	for key, at := range next {
		if !at.After(now) {
			due[key] = struct{}{}
		}
	}
	return due
}

func resetDNSTicker(ticker *time.Ticker, next map[string]time.Time, now time.Time) {
	delay := time.Hour
	for _, at := range next {
		candidate := at.Sub(now)
		if candidate < delay {
			delay = candidate
		}
	}
	if delay < time.Millisecond {
		delay = time.Millisecond
	}
	ticker.Reset(delay)
}

func syncDNSTargets(next map[string]time.Time, runtimeConfig *config.Runtime, now time.Time) {
	current := make(map[string]struct{})
	for _, endpoint := range runtimeConfig.Endpoints {
		if isFQDN(endpoint.Target) {
			current[targetKey(endpoint.Group, endpoint.Target)] = struct{}{}
		}
	}
	for key := range runtimeConfig.UnresolvedTargets {
		current[key] = struct{}{}
	}
	for key := range next {
		if _, exists := current[key]; !exists {
			delete(next, key)
		}
	}
	for key := range current {
		if _, exists := next[key]; !exists {
			next[key] = now
		}
	}
}

func syncLastGoodDNS(lastGood map[string]time.Time, runtimeConfig *config.Runtime, now time.Time) {
	current := make(map[string]struct{})
	for _, endpoint := range runtimeConfig.Endpoints {
		if !isFQDN(endpoint.Target) {
			continue
		}
		key := targetKey(endpoint.Group, endpoint.Target)
		current[key] = struct{}{}
		if _, exists := lastGood[key]; !exists {
			lastGood[key] = now
		}
	}
	for key := range lastGood {
		if _, exists := current[key]; !exists {
			if _, unresolved := runtimeConfig.UnresolvedTargets[key]; !unresolved {
				delete(lastGood, key)
			}
		}
	}
}

func isFQDN(target string) bool {
	_, err := netip.ParseAddr(target)
	return err != nil
}

func ExitCode(err error) int {
	if err == nil {
		return 0
	}
	if errors.Is(err, os.ErrPermission) {
		return 3
	}
	return 1
}
