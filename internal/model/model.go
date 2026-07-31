package model

import (
	"cmp"
	"crypto/sha256"
	"encoding/hex"
	"maps"
	"net/netip"
	"slices"
	"strconv"
	"strings"
	"time"
)

type Family string

const (
	IPv4 Family = "ipv4"
	IPv6 Family = "ipv6"
)

type Outcome string

const (
	// Scheduled is an internal lifecycle event. It is never exported as a
	// probe result, but lets the aggregator prove that a minute is complete.
	Scheduled Outcome = "scheduled"
	Success   Outcome = "success"
	Timeout   Outcome = "timeout"
	Missing   Outcome = "missing"
	Canceled  Outcome = "canceled"
)

type Endpoint struct {
	// Generation distinguishes separate activations of the same deterministic
	// endpoint identity without becoming an exported label.
	Generation  uint64
	ID          string
	PhaseKey    string
	Group       string
	Hostname    string
	Target      string
	Address     netip.Addr
	Family      Family
	Interface   string
	Source      netip.Addr
	Timeout     time.Duration
	PayloadSize int
	Labels      map[string]string
	ActivatedAt time.Time
}

func (e Endpoint) LabelMap() map[string]string {
	out := maps.Clone(e.Labels)
	if out == nil {
		out = make(map[string]string)
	}
	out["group"] = e.Group
	out["hostname"] = e.Hostname
	out["target"] = e.Target
	out["address"] = e.Address.String()
	out["family"] = string(e.Family)
	return out
}

func (e Endpoint) SocketKey() string {
	iface := e.Interface
	if iface == "" {
		iface = "auto"
	}
	source := "auto"
	if e.Source.IsValid() {
		source = e.Source.String()
	}
	return strings.Join([]string{string(e.Family), iface, source}, "\x00")
}

func NewEndpointID(e Endpoint) string {
	labels := e.LabelMap()
	keys := slices.Sorted(maps.Keys(labels))
	parts := []string{
		e.Group,
		e.Hostname,
		e.Target,
		e.Address.String(),
		string(e.Family),
		e.SocketKey(),
		e.Timeout.String(),
		strconv.Itoa(e.PayloadSize),
	}
	for _, key := range keys {
		parts = append(parts, key, labels[key])
	}
	sum := sha256.Sum256([]byte(strings.Join(parts, "\x00")))
	return hex.EncodeToString(sum[:16])
}

func NewPhaseKey(e Endpoint) string {
	return strings.Join([]string{
		e.Group,
		e.Target,
		e.Address.String(),
		string(e.Family),
		e.SocketKey(),
	}, "\x00")
}

func SortEndpoints(endpoints []Endpoint) {
	slices.SortFunc(endpoints, func(a, b Endpoint) int {
		return cmp.Compare(a.ID, b.ID)
	})
}

type ProbeResult struct {
	Generation  uint64
	Endpoint    Endpoint
	ProbeID     uint64
	Outcome     Outcome
	Reason      string
	ScheduledAt time.Time
	SentAt      time.Time
	Deadline    time.Time
	RTT         time.Duration
}
