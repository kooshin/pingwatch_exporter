package config

import (
	"fmt"
	"strconv"
	"strings"
	"time"

	"go.yaml.in/yaml/v3"
)

type Duration struct {
	time.Duration
}

func (d *Duration) UnmarshalYAML(node *yaml.Node) error {
	if node.Kind != yaml.ScalarNode {
		return fmt.Errorf("duration must be a string")
	}
	v, err := time.ParseDuration(node.Value)
	if err != nil {
		return err
	}
	d.Duration = v
	return nil
}

type ByteSize int64

func (b *ByteSize) UnmarshalYAML(node *yaml.Node) error {
	if node.Kind != yaml.ScalarNode {
		return fmt.Errorf("byte size must be an integer or string")
	}
	if node.Tag == "!!int" {
		v, err := strconv.ParseInt(node.Value, 10, 64)
		if err != nil || v <= 0 {
			return fmt.Errorf("byte size must be positive")
		}
		*b = ByteSize(v)
		return nil
	}
	value := node.Value
	multipliers := map[string]int64{
		"KiB": 1 << 10,
		"MiB": 1 << 20,
		"GiB": 1 << 30,
	}
	for suffix, multiplier := range multipliers {
		if strings.HasSuffix(value, suffix) {
			n, err := strconv.ParseInt(strings.TrimSuffix(value, suffix), 10, 64)
			if err != nil || n <= 0 {
				return fmt.Errorf("invalid byte size %q", value)
			}
			*b = ByteSize(n * multiplier)
			return nil
		}
	}
	return fmt.Errorf("invalid byte size %q", value)
}

type Config struct {
	Version   int             `yaml:"version"`
	Server    ServerConfig    `yaml:"server"`
	Probe     ProbeConfig     `yaml:"probe"`
	ICMP      ICMPConfig      `yaml:"icmp"`
	Source    SourceConfig    `yaml:"source"`
	DNS       DNSConfig       `yaml:"dns"`
	Reload    ReloadConfig    `yaml:"reload"`
	Scheduler SchedulerConfig `yaml:"scheduler"`
	Tracker   TrackerConfig   `yaml:"tracker"`
	Limits    LimitsConfig    `yaml:"limits"`
	Groups    []GroupConfig   `yaml:"groups"`
}

type ServerConfig struct {
	Listen              string   `yaml:"listen"`
	ReadHeaderTimeout   Duration `yaml:"read_header_timeout"`
	WriteTimeout        Duration `yaml:"write_timeout"`
	IdleTimeout         Duration `yaml:"idle_timeout"`
	ShutdownTimeout     Duration `yaml:"shutdown_timeout"`
	MaxConcurrentScrape int      `yaml:"max_concurrent_scrapes"`
}

type ProbeConfig struct {
	Interval      Duration `yaml:"interval"`
	Timeout       Duration `yaml:"timeout"`
	PayloadSize   int      `yaml:"payload_size"`
	AddressFamily string   `yaml:"address_family"`
}

type ICMPConfig struct {
	SocketMode  string `yaml:"socket_mode"`
	IPv6Enabled bool   `yaml:"ipv6_enabled"`
}

type SourceConfig struct {
	Interface string `yaml:"interface"`
	IPv4      string `yaml:"ipv4"`
	IPv6      string `yaml:"ipv6"`
}

type DNSConfig struct {
	Refresh       Duration `yaml:"refresh"`
	Retry         Duration `yaml:"retry"`
	Timeout       Duration `yaml:"timeout"`
	Stale         Duration `yaml:"stale"`
	Jitter        string   `yaml:"jitter"`
	Multiple      string   `yaml:"multiple"`
	MaxConcurrent int      `yaml:"max_concurrent"`
}

type ReloadConfig struct {
	Interval Duration `yaml:"interval"`
}

type SchedulerConfig struct {
	MaxSendLag    Duration `yaml:"max_send_lag"`
	SendQueueSize int      `yaml:"send_queue_size"`
}

type TrackerConfig struct {
	EventQueueSize int `yaml:"event_queue_size"`
}

type LimitsConfig struct {
	MaxTargets          int      `yaml:"max_targets"`
	MaxEndpoints        int      `yaml:"max_endpoints"`
	MaxGroups           int      `yaml:"max_groups"`
	MaxTargetFileSize   ByteSize `yaml:"max_target_file_size"`
	MaxLabelValueLength int      `yaml:"max_label_value_length"`
}

type GroupConfig struct {
	Name        string             `yaml:"name"`
	TargetsFile string             `yaml:"targets_file"`
	Probe       *GroupProbeConfig  `yaml:"probe,omitempty"`
	Source      *GroupSourceConfig `yaml:"source,omitempty"`
	Labels      map[string]string  `yaml:"labels,omitempty"`
}

type GroupProbeConfig struct {
	Timeout       *Duration `yaml:"timeout,omitempty"`
	AddressFamily *string   `yaml:"address_family,omitempty"`
}

type GroupSourceConfig struct {
	Interface *string `yaml:"interface,omitempty"`
	IPv4      *string `yaml:"ipv4,omitempty"`
	IPv6      *string `yaml:"ipv6,omitempty"`
}

func Defaults() Config {
	return Config{
		Version: 1,
		Server: ServerConfig{
			Listen:              ":9427",
			ReadHeaderTimeout:   Duration{5 * time.Second},
			WriteTimeout:        Duration{15 * time.Second},
			IdleTimeout:         Duration{60 * time.Second},
			ShutdownTimeout:     Duration{15 * time.Second},
			MaxConcurrentScrape: 2,
		},
		Probe: ProbeConfig{
			Interval:      Duration{time.Second},
			Timeout:       Duration{2 * time.Second},
			PayloadSize:   56,
			AddressFamily: "all",
		},
		ICMP: ICMPConfig{SocketMode: "datagram"},
		DNS: DNSConfig{
			Refresh:       Duration{5 * time.Minute},
			Retry:         Duration{30 * time.Second},
			Timeout:       Duration{3 * time.Second},
			Stale:         Duration{time.Hour},
			Jitter:        "10%",
			Multiple:      "all",
			MaxConcurrent: 50,
		},
		Reload:    ReloadConfig{Interval: Duration{5 * time.Second}},
		Scheduler: SchedulerConfig{MaxSendLag: Duration{100 * time.Millisecond}, SendQueueSize: 1024},
		Tracker:   TrackerConfig{EventQueueSize: 16384},
		Limits: LimitsConfig{
			MaxTargets:          6000,
			MaxEndpoints:        10000,
			MaxGroups:           100,
			MaxTargetFileSize:   ByteSize(1 << 20),
			MaxLabelValueLength: 256,
		},
	}
}
