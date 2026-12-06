package source

import (
	"context"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/thinker0/aurproxy-go/internal/config"
	"github.com/thinker0/aurproxy-go/internal/metrics"
)

func TestStaticListSourceRequiresNonEmptyServerList(t *testing.T) {
	cases := []struct {
		name string
		raw  map[string]any
	}{
		{
			name: "empty server_list",
			raw: map[string]any{
				"server_list": []any{},
				"cluster":     "c",
				"role":        "r",
				"environment": "e",
				"job":         "j",
			},
		},
		{
			name: "missing server_list",
			raw: map[string]any{
				"cluster": "c",
			},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := NewStaticListSource(tc.raw, nil, nil, nil); err == nil {
				t.Fatalf("expected error for %s", tc.name)
			}
		})
	}
}

func TestCuratorSlugStabilityAndMissingPort(t *testing.T) {
	src, err := NewCuratorSource(map[string]any{
		"path":       "/services/test",
		"zk_servers": "127.0.0.1:2181",
	}, nil, nil, nil, nil, nil)
	if err != nil {
		t.Fatalf("NewCuratorSource: %v", err)
	}
	slug1 := src.Slug()
	slug2 := src.Slug()
	if slug1 == "" || slug1 != slug2 {
		t.Fatalf("expected stable non-empty slug, got %q and %q", slug1, slug2)
	}

	if _, err := ParseCuratorInstance("member-1", []byte(`{"address":"127.0.0.1"}`)); err == nil || !strings.Contains(err.Error(), "port") {
		t.Fatalf("expected missing port error, got %v", err)
	}
}

func TestAuroraSourceCustomAnnouncerPath(t *testing.T) {
	for _, announcer := range []string{"aurora", "/aurora"} {
		src, err := NewAuroraSource(map[string]any{
			"role":                     "www",
			"environment":              "devel",
			"job":                      "tracker",
			"zk_servers":               "localhost:2181",
			"announcer_serverset_path": announcer,
		}, nil, nil, nil, nil, nil)
		if err != nil {
			t.Fatalf("NewAuroraSource(%q): %v", announcer, err)
		}
		want := "/aurora/www/devel/tracker"
		if src.opts.Path != want {
			t.Fatalf("announcer=%q: got path %q, want %q", announcer, src.opts.Path, want)
		}
	}
}

func TestServerSetParseErrorAndJoinLeaveMetrics(t *testing.T) {
	zkClient := newMockZK(map[string][]byte{
		"member_0000000001": []byte(`{"serviceEndpoint":{"host":"10.0.0.1","port":8080},"additionalEndpoints":{},"status":"ALIVE","shard":0}`),
		"member_bad":        []byte(`{"serviceEndpoint":{"host":"10.0.0.2"}}`),
	})
	m := metrics.NewWithLabels("h", "e", "d", false)
	src, err := NewServerSetSource(ServerSetOptions{
		Path:      "/test/path",
		ZKServers: "127.0.0.1:2181",
	}, nil, m, nil, nil, nil)
	if err != nil {
		t.Fatalf("NewServerSetSource: %v", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	if err := src.StartWithClient(ctx, zkClient); err != nil {
		t.Fatalf("StartWithClient: %v", err)
	}
	defer src.Stop()

	// Wait for initial member join & parse error.
	deadline := time.Now().Add(2 * time.Second)
	for len(src.Endpoints()) != 1 && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	if len(src.Endpoints()) != 1 {
		t.Fatalf("expected 1 valid endpoint, got %d", len(src.Endpoints()))
	}

	// Remove valid member to record leave metric.
	zkClient.del("member_0000000001")
	deadline = time.Now().Add(2 * time.Second)
	for len(src.Endpoints()) != 0 && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}

	textBytes, err := m.RenderText()
	if err != nil {
		t.Fatalf("RenderText: %v", err)
	}
	text := string(textBytes)
	for _, want := range []string{
		`aurproxy_serverset_member_parse_error_total{domain="d",env="e",host="h"} `,
		`aurproxy_source_discovery_joined_total{domain="d",env="e",host="h",source_type="serversetsource"} 1`,
		`aurproxy_source_discovery_left_total{domain="d",env="e",host="h",source_type="serversetsource"} 1`,
	} {
		if !strings.Contains(text, want) {
			t.Errorf("missing %q in metrics output:\n%s", want, text)
		}
	}
	if strings.Contains(text, `aurproxy_serverset_member_parse_error_total{domain="d",env="e",host="h"} 0`) {
		t.Errorf("expected serverset_member_parse_error_total > 0")
	}
}

func TestStaticListSourceStopClearsMultipleEndpoints(t *testing.T) {
	src, err := NewStaticListSource(map[string]any{
		"server_list": []any{
			map[string]any{"host": "127.0.0.1", "port": 8080},
			map[string]any{"host": "127.0.0.1", "port": 8081},
		},
		"cluster":     "c",
		"role":        "r",
		"environment": "e",
		"job":         "j",
	}, nil, nil, nil)
	if err != nil {
		t.Fatalf("NewStaticListSource: %v", err)
	}

	var mu sync.Mutex
	var removed []string
	src.RegisterOnRemove(func(_ Source, ep config.SourceEndpoint) {
		mu.Lock()
		removed = append(removed, ep.Key())
		mu.Unlock()
	})

	if err := src.Start(context.Background()); err != nil {
		t.Fatalf("Start: %v", err)
	}
	if len(src.Endpoints()) != 2 {
		t.Fatalf("expected 2 endpoints after Start, got %d", len(src.Endpoints()))
	}

	src.Stop()
	if len(src.Endpoints()) != 0 {
		t.Fatalf("expected 0 endpoints after Stop, got %d", len(src.Endpoints()))
	}
	mu.Lock()
	defer mu.Unlock()
	if len(removed) != 2 {
		t.Fatalf("expected 2 onRemove callbacks on Stop, got %v", removed)
	}
}
