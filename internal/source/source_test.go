package source

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/go-zookeeper/zk"
	"github.com/thinker0/aurproxy-go/internal/config"
	"github.com/thinker0/aurproxy-go/internal/metrics"
	"github.com/thinker0/aurproxy-go/internal/share"
)

type mockZK struct {
	mu          sync.Mutex
	exists      bool
	children    map[string][]byte
	childrenChs []chan zk.Event
	sessionCh   chan zk.Event
}

func newMockZK(initial map[string][]byte) *mockZK {
	cp := make(map[string][]byte, len(initial))
	for k, v := range initial {
		cp[k] = v
	}
	return &mockZK{
		exists:    true,
		children:  cp,
		sessionCh: make(chan zk.Event, 4),
	}
}

func (m *mockZK) ExistsW(string) (bool, *zk.Stat, <-chan zk.Event, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.exists, &zk.Stat{}, make(chan zk.Event, 1), nil
}

func (m *mockZK) ChildrenW(string) ([]string, *zk.Stat, <-chan zk.Event, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if !m.exists {
		return nil, nil, nil, zk.ErrNoNode
	}
	names := make([]string, 0, len(m.children))
	for k := range m.children {
		names = append(names, k)
	}
	ch := make(chan zk.Event, 1)
	m.childrenChs = append(m.childrenChs, ch)
	return names, &zk.Stat{}, ch, nil
}

func (m *mockZK) Get(p string) ([]byte, *zk.Stat, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	for i := len(p) - 1; i >= 0; i-- {
		if p[i] == '/' {
			if data, ok := m.children[p[i+1:]]; ok {
				return data, &zk.Stat{}, nil
			}
			break
		}
	}
	return nil, nil, zk.ErrNoNode
}

func (m *mockZK) SessionEvents() (<-chan zk.Event, func()) { return m.sessionCh, func() {} }
func (m *mockZK) Chroot() string                            { return "" }
func (m *mockZK) Close()                                    {}

func (m *mockZK) put(name string, data []byte) {
	m.mu.Lock()
	m.children[name] = data
	chs := m.childrenChs
	m.childrenChs = nil
	m.mu.Unlock()
	for _, ch := range chs {
		ch <- zk.Event{Type: zk.EventNodeChildrenChanged}
	}
}

func (m *mockZK) del(name string) {
	m.mu.Lock()
	delete(m.children, name)
	chs := m.childrenChs
	m.childrenChs = nil
	m.mu.Unlock()
	for _, ch := range chs {
		ch <- zk.Event{Type: zk.EventNodeChildrenChanged}
	}
}

func TestMesosMasterLeaderElectionAndLastLeaderLeave(t *testing.T) {
	zkClient := newMockZK(map[string][]byte{
		"json.info_0000000002": []byte(`{"hostname":"mesos-2","port":5050}`),
		"json.info_0000000001": []byte(`{"hostname":"mesos-1","port":5050}`),
		"other_node":           []byte(`{"hostname":"ignored","port":9999}`),
	})
	m := metrics.NewWithLabels("h", "e", "d", false)
	src, err := NewMesosMasterSource(map[string]any{
		"mesos_master_path": "/mesos",
		"zk_servers":        "localhost:2181",
		"cluster":           "prod",
		"role":              "infra",
		"environment":       "prod",
		"job":               "mesos",
	}, nil, m, func() {}, nil, nil)
	if err != nil {
		t.Fatal(err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	if err := src.StartWithClient(ctx, zkClient); err != nil {
		t.Fatal(err)
	}
	defer src.Stop()

	// Lowest sequence ID must be elected: mesos-1.
	eps := src.Endpoints()
	if len(eps) != 1 || eps[0].Host != "mesos-1" || eps[0].Port != 5050 {
		t.Fatalf("expected mesos-1 as leader, got %+v", eps)
	}
	if eps[0].SourceLabel() != "prod.infra.prod.mesos.0" {
		t.Fatalf("unexpected source label: %q", eps[0].SourceLabel())
	}

	// Remove mesos-1 -> mesos-2 becomes leader.
	zkClient.del("json.info_0000000001")
	waitCondition(t, func() bool {
		eps := src.Endpoints()
		return len(eps) == 1 && eps[0].Host == "mesos-2"
	})

	// Remove last leader mesos-2 -> endpoints must become empty and currentLeader cleared (Python bug fix).
	zkClient.del("json.info_0000000002")
	waitCondition(t, func() bool {
		return len(src.Endpoints()) == 0
	})

	// Re-add mesos-3 -> must elect cleanly.
	zkClient.put("json.info_0000000003", []byte(`{"hostname":"mesos-3","port":5050}`))
	waitCondition(t, func() bool {
		eps := src.Endpoints()
		return len(eps) == 1 && eps[0].Host == "mesos-3"
	})
}

func TestCuratorAndServerSetSources(t *testing.T) {
	ssClient := newMockZK(map[string][]byte{
		"member_0000000001": []byte(`{
			"serviceEndpoint": {"host": "10.0.0.1", "port": 8080},
			"additionalEndpoints": {"http": {"host": "10.0.0.1", "port": 8081}, "health": {"host": "10.0.0.1", "port": 8082}},
			"status": "ALIVE",
			"shard": 3
		}`),
	})
	ss, err := NewAuroraSource(map[string]any{
		"role":        "web",
		"environment": "prod",
		"job":         "api",
		"zk_servers":  "zk1:2181",
		"endpoint":    "http",
		"cluster":     "c1",
	}, nil, nil, func() {}, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	if err := ss.StartWithClient(ctx, ssClient); err != nil {
		t.Fatal(err)
	}
	defer ss.Stop()

	eps := ss.Endpoints()
	if len(eps) != 1 || eps[0].Host != "10.0.0.1" || eps[0].Port != 8081 {
		t.Fatalf("unexpected serverset endpoints: %+v", eps)
	}
	if eps[0].PortForName("health") != 8082 {
		t.Fatalf("expected port_map health=8082, got %d", eps[0].PortForName("health"))
	}
	if eps[0].SourceLabel() != "c1.web.prod.api.3" {
		t.Fatalf("unexpected source label: %q", eps[0].SourceLabel())
	}

	curClient := newMockZK(map[string][]byte{
		"inst-1": []byte(`{"address":"10.1.2.3","port":9090}`),
		"inst-0": []byte(`{"address":"10.1.2.4","port":0}`), // port=0 valid check (matches Python curator fix)
	})
	cs, err := NewCuratorSource(map[string]any{
		"path":       "/services/demo",
		"zk_servers": "zk1:2181",
	}, nil, nil, func() {}, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := cs.StartWithClient(ctx, curClient); err != nil {
		t.Fatal(err)
	}
	defer cs.Stop()

	ceps := cs.Endpoints()
	if len(ceps) != 2 {
		t.Fatalf("expected 2 curator endpoints, got %+v", ceps)
	}
}

type fixedShareAdjuster struct{ val float64 }

func (f fixedShareAdjuster) Start(context.Context) {}
func (f fixedShareAdjuster) Stop()                 {}
func (f fixedShareAdjuster) AuditableShare() (float64, config.AuditItem) {
	return f.val, config.AuditItem{Name: "fixed", Value: "custom"}
}

func TestGroupManagerWeightNormalizationAndOverflow(t *testing.T) {
	halfFactory := []share.Factory{
		func(config.SourceEndpoint, func()) share.Adjuster { return fixedShareAdjuster{val: 0.5} },
	}
	primary, err := NewStaticSource(map[string]any{"name": "p1", "host": "10.0.0.1", "port": 8080}, func() {}, halfFactory, nil)
	if err != nil {
		t.Fatal(err)
	}
	overflow, err := NewStaticSource(map[string]any{"name": "o1", "host": "10.0.0.2", "port": 8080}, func() {}, nil, nil)
	if err != nil {
		t.Fatal(err)
	}

	thresh := 80 // 0.80 -> primary avg share 0.5 < 0.8 -> overflow factor = (1-0.8)*0.5 = 0.1
	gm, err := NewGroupManager([]Source{primary}, []Source{overflow}, &thresh, func() {}, nil)
	if err != nil {
		t.Fatal(err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	past := time.Now().Add(-time.Minute)
	if err := gm.Start(ctx, &past); err != nil {
		t.Fatal(err)
	}
	defer gm.Stop()

	eps := gm.Endpoints()
	if len(eps) != 2 {
		t.Fatalf("expected 2 endpoints, got %d", len(eps))
	}
	// Primary: share=0.5, epsFactor=0.5 -> norm=0.25 -> weight=2500
	if eps[0].Host != "10.0.0.1" || eps[0].Weight != 2500 {
		t.Fatalf("unexpected primary endpoint: %+v", eps[0])
	}
	// Overflow: share=1.0, oepsFactor=(1-0.8)*0.5=0.09999999999999998 -> int(weight)=999 (IEEE-754 parity with Python)
	if eps[1].Host != "10.0.0.2" || eps[1].Weight != 999 {
		t.Fatalf("unexpected overflow endpoint: %+v", eps[1])
	}
}

func TestParseServerSetMemberRejectsEmptyHostOrPort(t *testing.T) {
	if _, err := ParseServerSetMember("m1", []byte(`{"serviceEndpoint":{"host":"","port":80},"additionalEndpoints":{},"status":"ALIVE"}`)); err == nil {
		t.Fatalf("expected error for empty host")
	}
	if _, err := ParseServerSetMember("m2", []byte(`{"serviceEndpoint":{"host":"10.0.0.1","port":0},"additionalEndpoints":{},"status":"ALIVE"}`)); err == nil {
		t.Fatalf("expected error for zero port")
	}
}

func TestMesosMasterStopDoesNotPhantomPromote(t *testing.T) {
	zkClient := newMockZK(map[string][]byte{
		"json.info_0000000001": []byte(`{"hostname":"mesos-1","port":5050}`),
		"json.info_0000000002": []byte(`{"hostname":"mesos-2","port":5050}`),
		"json.info_0000000003": []byte(`{"hostname":"mesos-3","port":5050}`),
	})
	m := metrics.NewWithLabels("h", "e", "d", false)
	src, err := NewMesosMasterSource(map[string]any{
		"mesos_master_path": "/mesos",
		"zk_servers":        "localhost:2181",
	}, nil, m, func() {}, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	if err := src.StartWithClient(ctx, zkClient); err != nil {
		t.Fatal(err)
	}
	src.Stop()

	snap, err := m.JSONSnapshot()
	if err != nil {
		t.Fatal(err)
	}
	if snap["source_discovery_joined"] != 1 {
		t.Fatalf("expected exactly 1 join (no phantom promotions on Stop), got %v", snap["source_discovery_joined"])
	}
}

func TestBaseSourceRefcountPreventsPrematureRemoval(t *testing.T) {
	s, err := NewStaticSource(map[string]any{"name": "s", "host": "10.0.0.1", "port": 8080}, nil, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	ep := config.SourceEndpoint{Host: "10.0.0.1", Port: 8080}
	s.Add(ep)
	s.Add(ep) // Overlapping znode for same host:port
	s.Remove(ep)
	if len(s.Endpoints()) != 1 {
		t.Fatalf("expected endpoint to remain while refcount==1, got %d", len(s.Endpoints()))
	}
	s.Remove(ep)
	if len(s.Endpoints()) != 0 {
		t.Fatalf("expected endpoint removed when refcount==0, got %d", len(s.Endpoints()))
	}
}

func waitCondition(t *testing.T, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("condition not met before timeout")
}
