package lifecycle

import (
	"context"
	"reflect"
	"strings"
	"testing"
)

func TestLifecycleLIFOShutdownAndPanicRecovery(t *testing.T) {
	m := NewManager(nil)
	var order []string
	m.RegisterShutdown(func() { order = append(order, "first") })
	m.RegisterShutdown(func() {
		order = append(order, "panic-hook")
		panic("boom")
	})
	m.RegisterShutdown(func() { order = append(order, "last") })

	if ok, msg := m.CheckHealth(context.Background()); !ok || msg != "OK" {
		t.Fatalf("expected healthy before shutdown, got ok=%v msg=%q", ok, msg)
	}

	m.ExecuteShutdown()
	m.ExecuteShutdown() // Idempotent

	want := []string{"last", "panic-hook", "first"}
	if !reflect.DeepEqual(order, want) {
		t.Fatalf("shutdown order mismatch: got %v, want %v", order, want)
	}
	if !m.IsShuttingDown() {
		t.Fatalf("expected IsShuttingDown=true")
	}
	if ok, msg := m.CheckHealth(context.Background()); ok || !strings.Contains(msg, "shutting down") {
		t.Fatalf("expected unhealthy after shutdown, got ok=%v msg=%q", ok, msg)
	}
}

func TestLifecycleHealthCheckAggregation(t *testing.T) {
	m := NewManager(nil)
	m.RegisterHealthCheck(func(context.Context) (bool, string) { return true, "OK" })
	m.RegisterHealthCheck(func(context.Context) (bool, string) { return false, "elb failed" })
	m.RegisterHealthCheck(func(context.Context) (bool, string) { return false, "gw failed" })

	ok, msg := m.CheckHealth(context.Background())
	if ok || msg != "elb failed; gw failed" {
		t.Fatalf("unexpected health aggregation: ok=%v msg=%q", ok, msg)
	}
}
