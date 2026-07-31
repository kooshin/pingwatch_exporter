package metrics

import (
	"maps"
	"net/netip"
	"runtime"
	"sort"
	"sync/atomic"
	"time"

	"github.com/prometheus/client_golang/prometheus"

	"pingwatch_exporter/internal/aggregate"
	"pingwatch_exporter/internal/config"
	"pingwatch_exporter/internal/model"
)

type Metrics struct {
	aggregate *aggregate.Aggregator
	ready     atomic.Bool

	Ready            prometheus.Gauge
	IPv6Enabled      prometheus.Gauge
	Targets          *prometheus.GaugeVec
	Endpoints        *prometheus.GaugeVec
	Unresolved       *prometheus.GaugeVec
	Pending          prometheus.Gauge
	SocketUp         *prometheus.GaugeVec
	SchedulerMisses  *prometheus.CounterVec
	SchedulerLag     prometheus.Histogram
	SendErrors       *prometheus.CounterVec
	Receives         *prometheus.CounterVec
	DNS              *prometheus.CounterVec
	ConfigGeneration prometheus.Gauge
	ConfigReloadTime prometheus.Gauge
	ReloadOK         prometheus.Gauge
	Reloads          *prometheus.CounterVec
	ClockJumps       *prometheus.CounterVec
	ReloadFailures   prometheus.Gauge
	ReloadFailureAt  prometheus.Gauge
	DNSRejected      *prometheus.CounterVec
	FatalOverloads   *prometheus.CounterVec
	QueueDepth       *prometheus.GaugeVec
	BuildInfo        *prometheus.GaugeVec
}

func New(registry *prometheus.Registry, aggregator *aggregate.Aggregator, version, revision string) *Metrics {
	m := &Metrics{
		aggregate:       aggregator,
		Ready:           prometheus.NewGauge(prometheus.GaugeOpts{Name: "pingwatch_ready", Help: "Whether scheduling is active and required sockets are healthy."}),
		IPv6Enabled:     prometheus.NewGauge(prometheus.GaugeOpts{Name: "pingwatch_ipv6_enabled", Help: "Whether IPv6 probing is enabled."}),
		Targets:         prometheus.NewGaugeVec(prometheus.GaugeOpts{Name: "pingwatch_targets", Help: "Enabled target rows."}, []string{"group"}),
		Endpoints:       prometheus.NewGaugeVec(prometheus.GaugeOpts{Name: "pingwatch_endpoints", Help: "Active concrete endpoints."}, []string{"group", "family"}),
		Unresolved:      prometheus.NewGaugeVec(prometheus.GaugeOpts{Name: "pingwatch_unresolved", Help: "Enabled FQDN targets without a usable address."}, []string{"group"}),
		Pending:         prometheus.NewGauge(prometheus.GaugeOpts{Name: "pingwatch_pending", Help: "Sent probes awaiting completion."}),
		SocketUp:        prometheus.NewGaugeVec(prometheus.GaugeOpts{Name: "pingwatch_socket_up", Help: "Health of each required socket."}, []string{"family", "interface", "source"}),
		SchedulerMisses: prometheus.NewCounterVec(prometheus.CounterOpts{Name: "pingwatch_sched_missed_total", Help: "Pre-send missed probe opportunities."}, []string{"reason"}),
		SchedulerLag: prometheus.NewHistogram(prometheus.HistogramOpts{
			Name: "pingwatch_sched_lag_seconds", Help: "Delay from intended schedule to send attempt.",
			Buckets: []float64{0.0005, 0.001, 0.0025, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1},
		}),
		SendErrors:       prometheus.NewCounterVec(prometheus.CounterOpts{Name: "pingwatch_send_errors_total", Help: "ICMP write failures."}, []string{"family", "reason"}),
		Receives:         prometheus.NewCounterVec(prometheus.CounterOpts{Name: "pingwatch_recv_total", Help: "Received ICMP packet classifications."}, []string{"family", "outcome"}),
		DNS:              prometheus.NewCounterVec(prometheus.CounterOpts{Name: "pingwatch_dns_total", Help: "DNS lookup outcomes."}, []string{"result"}),
		ConfigGeneration: prometheus.NewGauge(prometheus.GaugeOpts{Name: "pingwatch_config_generation", Help: "Active configuration generation."}),
		ConfigReloadTime: prometheus.NewGauge(prometheus.GaugeOpts{Name: "pingwatch_config_last_reload_seconds", Help: "Unix time of the last changed config activation."}),
		ReloadOK:         prometheus.NewGauge(prometheus.GaugeOpts{Name: "pingwatch_reload_ok", Help: "Whether the last config load succeeded."}),
		Reloads:          prometheus.NewCounterVec(prometheus.CounterOpts{Name: "pingwatch_reloads_total", Help: "Configuration reload outcomes."}, []string{"result"}),
		ClockJumps:       prometheus.NewCounterVec(prometheus.CounterOpts{Name: "pingwatch_clock_jumps_total", Help: "Detected wall-clock jumps."}, []string{"direction"}),
		ReloadFailures:   prometheus.NewGauge(prometheus.GaugeOpts{Name: "pingwatch_config_consecutive_reload_failures", Help: "Consecutive failed configuration reload attempts."}),
		ReloadFailureAt:  prometheus.NewGauge(prometheus.GaugeOpts{Name: "pingwatch_config_last_reload_failure_seconds", Help: "Unix time of the most recent failed configuration reload."}),
		DNSRejected:      prometheus.NewCounterVec(prometheus.CounterOpts{Name: "pingwatch_dns_updates_rejected_total", Help: "Rejected transactional DNS updates."}, []string{"reason"}),
		FatalOverloads:   prometheus.NewCounterVec(prometheus.CounterOpts{Name: "pingwatch_fatal_overloads_total", Help: "Fatal fail-closed overload events."}, []string{"reason"}),
		QueueDepth:       prometheus.NewGaugeVec(prometheus.GaugeOpts{Name: "pingwatch_queue_depth", Help: "Current bounded internal queue depth."}, []string{"queue"}),
		BuildInfo:        prometheus.NewGaugeVec(prometheus.GaugeOpts{Name: "pingwatch_build_info", Help: "Build information."}, []string{"version", "revision", "goversion"}),
	}
	registry.MustRegister(
		prometheus.NewProcessCollector(prometheus.ProcessCollectorOpts{}),
		prometheus.NewGoCollector(),
		m, m.Ready, m.IPv6Enabled, m.Targets, m.Endpoints, m.Unresolved, m.Pending,
		m.SocketUp, m.SchedulerMisses, m.SchedulerLag, m.SendErrors, m.Receives, m.DNS,
		m.ConfigGeneration, m.ConfigReloadTime, m.ReloadOK, m.Reloads, m.ClockJumps,
		m.ReloadFailures, m.ReloadFailureAt, m.DNSRejected, m.FatalOverloads, m.QueueDepth, m.BuildInfo,
	)
	m.BuildInfo.WithLabelValues(version, revision, runtime.Version()).Set(1)
	m.ConfigGeneration.Set(1)
	m.ConfigReloadTime.SetToCurrentTime()
	m.ReloadOK.Set(1)
	return m
}

func (m *Metrics) Describe(ch chan<- *prometheus.Desc) {}

func (m *Metrics) Collect(ch chan<- prometheus.Metric) {
	for _, state := range m.aggregate.States() {
		labels := state.Endpoint.LabelMap()
		initialized := 0.0
		if state.Initialized {
			initialized = 1
		}
		ch <- constMetric("pingwatch_initialized", "Whether an endpoint has a valid result.", labels, initialized)
		up := 0.0
		if state.Up {
			up = 1
		}
		ch <- constMetric("pingwatch_target_up", "Last valid endpoint result.", labels, up)
	}
	snapshot := m.aggregate.Snapshot()
	if snapshot == nil {
		return
	}
	ch <- prometheus.MustNewConstMetric(
		prometheus.NewDesc("pingwatch_window_start_seconds", "Start of the latest finalized UTC minute.", nil, nil),
		prometheus.GaugeValue, float64(snapshot.WindowStart.Unix()),
	)
	for _, sample := range snapshot.Samples {
		labels := sample.Endpoint.LabelMap()
		timestamp := snapshot.WindowStart
		for result, value := range map[string]uint64{
			"success": sample.Counts.Success, "timeout": sample.Counts.Timeout, "missing": sample.Counts.Missing,
		} {
			resultLabels := maps.Clone(labels)
			resultLabels["result"] = result
			ch <- prometheus.NewMetricWithTimestamp(timestamp,
				constMetric("pingwatch_probes", "Probe outcomes in the finalized minute.", resultLabels, float64(value)))
		}
		valid := sample.Counts.Success + sample.Counts.Timeout
		if valid > 0 {
			ch <- prometheus.NewMetricWithTimestamp(timestamp,
				constMetric("pingwatch_loss_ratio", "Packet loss ratio in the finalized minute.", labels,
					float64(sample.Counts.Timeout)/float64(valid)))
		}
		if sample.Counts.Success > 0 {
			ch <- prometheus.NewMetricWithTimestamp(timestamp,
				constMetric("pingwatch_rtt_avg_seconds", "Average successful RTT in the finalized minute.", labels,
					sample.Counts.RTTSum.Seconds()/float64(sample.Counts.Success)))
		}
	}
}

func constMetric(name, help string, labels map[string]string, value float64) prometheus.Metric {
	keys := make([]string, 0, len(labels))
	for key := range labels {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	values := make([]string, 0, len(keys))
	for _, key := range keys {
		values = append(values, labels[key])
	}
	return prometheus.MustNewConstMetric(prometheus.NewDesc(name, help, keys, nil), prometheus.GaugeValue, value, values...)
}

func (m *Metrics) SetRuntime(runtimeConfig *config.Runtime) {
	m.Targets.Reset()
	m.Endpoints.Reset()
	m.Unresolved.Reset()
	m.IPv6Enabled.Set(boolFloat(runtimeConfig.Config.ICMP.IPv6Enabled))
	for group, count := range runtimeConfig.Targets {
		m.Targets.WithLabelValues(group).Set(float64(count))
		m.Unresolved.WithLabelValues(group).Set(float64(runtimeConfig.Unresolved[group]))
		m.Endpoints.WithLabelValues(group, "ipv4").Set(0)
		if runtimeConfig.Config.ICMP.IPv6Enabled {
			m.Endpoints.WithLabelValues(group, "ipv6").Set(0)
		}
	}
	for _, endpoint := range runtimeConfig.Endpoints {
		m.Endpoints.WithLabelValues(endpoint.Group, string(endpoint.Family)).Inc()
	}
}

func (m *Metrics) SetReady(ready bool) {
	m.ready.Store(ready)
	m.Ready.Set(boolFloat(ready))
}
func (m *Metrics) IsReady() bool        { return m.ready.Load() }
func (m *Metrics) SetPending(value int) { m.Pending.Set(float64(value)) }
func (m *Metrics) ResetSockets()        { m.SocketUp.Reset() }
func (m *Metrics) SetSocket(family model.Family, interfaceName string, source netip.Addr, up bool) {
	if interfaceName == "" {
		interfaceName = "auto"
	}
	sourceText := "auto"
	if source.IsValid() {
		sourceText = source.String()
	}
	m.SocketUp.WithLabelValues(string(family), interfaceName, sourceText).Set(boolFloat(up))
}
func (m *Metrics) ObserveLag(value time.Duration) { m.SchedulerLag.Observe(value.Seconds()) }
func (m *Metrics) SchedulerMiss(reason string)    { m.SchedulerMisses.WithLabelValues(reason).Inc() }
func (m *Metrics) SendError(family model.Family, reason string) {
	m.SendErrors.WithLabelValues(string(family), reason).Inc()
}
func (m *Metrics) Receive(family model.Family, outcome string) {
	m.Receives.WithLabelValues(string(family), outcome).Inc()
}
func (m *Metrics) ClockJump(direction string)  { m.ClockJumps.WithLabelValues(direction).Inc() }
func (m *Metrics) FatalOverload(reason string) { m.FatalOverloads.WithLabelValues(reason).Inc() }
func (m *Metrics) SetQueueDepth(queue string, depth int) {
	m.QueueDepth.WithLabelValues(queue).Set(float64(depth))
}

func boolFloat(value bool) float64 {
	if value {
		return 1
	}
	return 0
}
