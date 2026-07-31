package metrics

import (
	"net/netip"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"

	"pingwatch_exporter/internal/aggregate"
	"pingwatch_exporter/internal/model"
)

func TestResetSocketsPublishesOnlyActiveGeneration(t *testing.T) {
	registry := prometheus.NewRegistry()
	metricSet := New(registry, aggregate.NewWithSendLag(nil, 100*time.Millisecond, nil), "test", "test")
	metricSet.SetSocket(model.IPv4, "", netip.Addr{}, true)
	metricSet.SetSocket(model.IPv6, "old0", netip.MustParseAddr("2001:db8::1"), true)

	metricSet.ResetSockets()
	metricSet.SetSocket(model.IPv4, "", netip.Addr{}, true)

	families, err := registry.Gather()
	if err != nil {
		t.Fatal(err)
	}
	for _, family := range families {
		if family.GetName() != "pingwatch_socket_up" {
			continue
		}
		if len(family.Metric) != 1 {
			t.Fatalf("socket metric count = %d, want 1 active socket", len(family.Metric))
		}
		labels := family.Metric[0].Label
		for _, label := range labels {
			if label.GetName() == "family" && label.GetValue() != "ipv4" {
				t.Fatalf("stale socket family remains: %q", label.GetValue())
			}
		}
		return
	}
	t.Fatal("pingwatch_socket_up was not published")
}
