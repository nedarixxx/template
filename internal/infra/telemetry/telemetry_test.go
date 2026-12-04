package telemetry_test

import (
	"context"
	"testing"

	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"

	"github.com/nedarixxx/template/internal/infra/telemetry"
)

func TestRegisterPositionPoolGauges_ExportsAsGauge(t *testing.T) {
	reader := sdkmetric.NewManualReader()
	mp := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))
	defer func() { _ = mp.Shutdown(context.Background()) }()

	meter := mp.Meter("trip-service-test")

	reg, err := telemetry.RegisterPositionPoolGauges(
		meter,
		func() int64 { return 7 },
		func() int64 { return 3 },
	)
	if err != nil {
		t.Fatalf("unexpected error registering gauges: %v", err)
	}
	defer func() { _ = reg.Unregister() }()

	var rm metricdata.ResourceMetrics
	if err := reader.Collect(context.Background(), &rm); err != nil {
		t.Fatalf("collect metrics failed: %v", err)
	}

	expected := map[string]int64{
		"tripgo.position_requests.queue.size":     7,
		"tripgo.position_requests.workers.active": 3,
	}

	seen := make(map[string]bool, 2)
	for _, sm := range rm.ScopeMetrics {
		for _, m := range sm.Metrics {
			wantVal, ok := expected[m.Name]
			if !ok {
				continue
			}
			gauge, isGauge := m.Data.(metricdata.Gauge[int64])
			if !isGauge {
				t.Fatalf("expected metric %s to be Gauge[int64], got %T", m.Name, m.Data)
			}
			if len(gauge.DataPoints) != 1 || gauge.DataPoints[0].Value != wantVal {
				t.Fatalf("expected metric %s value %d, got %+v", m.Name, wantVal, gauge.DataPoints)
			}
			seen[m.Name] = true
		}
	}

	for name := range expected {
		if !seen[name] {
			t.Fatalf("expected metric %s to be collected", name)
		}
	}
}

func TestRegisterConsumerLagGauge_ExportsAsGauge(t *testing.T) {
	reader := sdkmetric.NewManualReader()
	mp := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))
	defer func() { _ = mp.Shutdown(context.Background()) }()

	meter := mp.Meter("trip-service-test")

	reg, err := telemetry.RegisterConsumerLagGauge(
		meter,
		"trip.commands.v1",
		func() map[int32]int64 {
			return map[int32]int64{0: 5, 1: 0}
		},
	)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	defer func() { _ = reg.Unregister() }()

	var rm metricdata.ResourceMetrics
	if err := reader.Collect(context.Background(), &rm); err != nil {
		t.Fatalf("collect failed: %v", err)
	}

	var found bool
	for _, sm := range rm.ScopeMetrics {
		for _, m := range sm.Metrics {
			if m.Name != "tripgo.commands.consumer.lag" {
				continue
			}
			gauge, ok := m.Data.(metricdata.Gauge[int64])
			if !ok {
				t.Fatalf("expected Gauge[int64], got %T", m.Data)
			}
			if len(gauge.DataPoints) != 2 {
				t.Fatalf("expected 2 partition data points, got %d", len(gauge.DataPoints))
			}
			found = true
		}
	}
	if !found {
		t.Fatalf("expected tripgo.commands.consumer.lag metric")
	}
}
