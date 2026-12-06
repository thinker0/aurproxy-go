package metrics

import (
	"strings"
	"testing"
)

func TestMetricsRenderAndOmitZero(t *testing.T) {
	m := NewWithLabels("host1", "prod", "example.com", false)
	m.UpdateAttempted.Inc()
	m.NginxActiveConnections.Set(42)

	out, err := m.RenderText()
	if err != nil {
		t.Fatalf("RenderText failed: %v", err)
	}
	text := string(out)
	for _, want := range []string{
		`aurproxy_update_attempted_total{domain="example.com",env="prod",host="host1"} 1`,
		`aurproxy_nginx_active_connections{domain="example.com",env="prod",host="host1"} 42`,
		`aurproxy_update_succeeded_total{domain="example.com",env="prod",host="host1"} 0`,
	} {
		if !strings.Contains(text, want) {
			t.Errorf("expected %q in output:\n%s", want, text)
		}
	}

	m.OmitZero = true
	omitted, err := m.RenderText()
	if err != nil {
		t.Fatalf("RenderText(omitZero) failed: %v", err)
	}
	if strings.Contains(string(omitted), "aurproxy_update_succeeded_total") {
		t.Errorf("expected zero counter to be omitted, got:\n%s", string(omitted))
	}

	snap, err := m.JSONSnapshot()
	if err != nil {
		t.Fatalf("JSONSnapshot failed: %v", err)
	}
	if snap["update_attempted"] != 1 || snap["nginx_active_connections"] != 42 {
		t.Errorf("unexpected JSONSnapshot: %+v", snap)
	}
}
