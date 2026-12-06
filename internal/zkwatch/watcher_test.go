package zkwatch

import (
	"context"
	"encoding/json"
	"sync"
	"testing"
	"time"

	"github.com/go-zookeeper/zk"
)

type fakeZKClient struct {
	mu          sync.Mutex
	exists      bool
	children    map[string][]byte
	existsChs   []chan zk.Event
	childrenChs []chan zk.Event
	sessionCh   chan zk.Event
}

func newFakeZKClient() *fakeZKClient {
	return &fakeZKClient{
		children:  make(map[string][]byte),
		sessionCh: make(chan zk.Event, 8),
	}
}

func (f *fakeZKClient) ExistsW(p string) (bool, *zk.Stat, <-chan zk.Event, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	ch := make(chan zk.Event, 1)
	f.existsChs = append(f.existsChs, ch)
	return f.exists, &zk.Stat{}, ch, nil
}

func (f *fakeZKClient) ChildrenW(p string) ([]string, *zk.Stat, <-chan zk.Event, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if !f.exists {
		return nil, nil, nil, zk.ErrNoNode
	}
	names := make([]string, 0, len(f.children))
	for k := range f.children {
		names = append(names, k)
	}
	ch := make(chan zk.Event, 1)
	f.childrenChs = append(f.childrenChs, ch)
	return names, &zk.Stat{}, ch, nil
}

func (f *fakeZKClient) Get(p string) ([]byte, *zk.Stat, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	// strip leading parent path
	for i := len(p) - 1; i >= 0; i-- {
		if p[i] == '/' {
			name := p[i+1:]
			if data, ok := f.children[name]; ok {
				return data, &zk.Stat{}, nil
			}
			break
		}
	}
	return nil, nil, zk.ErrNoNode
}

func (f *fakeZKClient) SessionEvents() (<-chan zk.Event, func()) {
	return f.sessionCh, func() {}
}

func (f *fakeZKClient) Chroot() string { return "" }

func (f *fakeZKClient) Close() {}

func (f *fakeZKClient) createParent() {
	f.mu.Lock()
	f.exists = true
	chs := f.existsChs
	f.existsChs = nil
	f.mu.Unlock()
	for _, ch := range chs {
		ch <- zk.Event{Type: zk.EventNodeCreated}
	}
}

func (f *fakeZKClient) deleteParent() {
	f.mu.Lock()
	f.exists = false
	f.children = make(map[string][]byte)
	chs := f.childrenChs
	f.childrenChs = nil
	f.mu.Unlock()
	for _, ch := range chs {
		ch <- zk.Event{Type: zk.EventNodeDeleted}
	}
}

func (f *fakeZKClient) setChild(name string, payload []byte) {
	f.mu.Lock()
	f.children[name] = payload
	chs := f.childrenChs
	f.childrenChs = nil
	f.mu.Unlock()
	for _, ch := range chs {
		ch <- zk.Event{Type: zk.EventNodeChildrenChanged}
	}
}

func (f *fakeZKClient) delChild(name string) {
	f.mu.Lock()
	delete(f.children, name)
	chs := f.childrenChs
	f.childrenChs = nil
	f.mu.Unlock()
	for _, ch := range chs {
		ch <- zk.Event{Type: zk.EventNodeChildrenChanged}
	}
}

func TestWatcherWaitBeforeCreateAndParentDeleteRecovery(t *testing.T) {
	client := newFakeZKClient()
	var mu sync.Mutex
	joined := map[string]string{}
	var begins, restarts, parseErrs int

	w := NewWatcher(WatcherConfig{
		Client: client,
		Path:   "/aurora/role/prod/app",
		Parse: func(child string, data []byte) (any, error) {
			var obj map[string]string
			if err := json.Unmarshal(data, &obj); err != nil {
				return nil, err
			}
			return obj["host"], nil
		},
		OnJoin: func(child string, member any) {
			mu.Lock()
			joined[child] = member.(string)
			mu.Unlock()
		},
		OnLeave: func(child string, _ any) {
			mu.Lock()
			delete(joined, child)
			mu.Unlock()
		},
		OnWatchBegin:   func() { mu.Lock(); begins++; mu.Unlock() },
		OnWatchRestart: func() { mu.Lock(); restarts++; mu.Unlock() },
		OnParseError:   func(string, error) { mu.Lock(); parseErrs++; mu.Unlock() },
		RetryInterval:  10 * time.Millisecond,
	})

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	if err := w.Start(ctx); err != nil {
		t.Fatalf("Start failed: %v", err)
	}
	defer w.Stop()

	// Parent doesn't exist yet -> create it and add one valid + one corrupt child.
	client.createParent()
	time.Sleep(30 * time.Millisecond)
	client.setChild("member_0001", []byte(`{"host":"10.0.0.1"}`))
	client.setChild("member_bad", []byte(`{not-json`))

	waitUntil(t, func() bool {
		mu.Lock()
		defer mu.Unlock()
		return joined["member_0001"] == "10.0.0.1" && parseErrs >= 1 && begins == 1
	})

	// Delete parent -> must emit OnLeave for all members and increment restart.
	client.deleteParent()
	waitUntil(t, func() bool {
		mu.Lock()
		defer mu.Unlock()
		return len(joined) == 0 && restarts >= 1
	})

	// Recreate parent with a new member -> must recover automatically.
	client.createParent()
	time.Sleep(30 * time.Millisecond)
	client.setChild("member_0002", []byte(`{"host":"10.0.0.2"}`))
	waitUntil(t, func() bool {
		mu.Lock()
		defer mu.Unlock()
		return joined["member_0002"] == "10.0.0.2" && begins == 2
	})
}

func waitUntil(t *testing.T, cond func() bool) {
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

type failingExistsClient struct {
	fakeZKClient
	err error
}

func (f *failingExistsClient) ExistsW(string) (bool, *zk.Stat, <-chan zk.Event, error) {
	return false, nil, nil, f.err
}

func TestWatcherPropagatesInitialZKError(t *testing.T) {
	client := &failingExistsClient{
		fakeZKClient: *newFakeZKClient(),
		err:          zk.ErrConnectionClosed,
	}
	w := NewWatcher(WatcherConfig{
		Client: client,
		Path:   "/aurora/role/prod/app",
		Parse:  func(_ string, data []byte) (any, error) { return string(data), nil },
	})
	if err := w.Start(context.Background()); err == nil {
		t.Fatalf("expected initial ZK error from Start(), got nil")
	}
}

func TestParseServerListWithChroot(t *testing.T) {
	servers, chroot := parseServerList("zk2:2181, zk1:2181/my/chroot/")
	if chroot != "/my/chroot" {
		t.Fatalf("expected chroot /my/chroot, got %q", chroot)
	}
	if len(servers) != 2 || servers[0] != "zk1:2181" || servers[1] != "zk2:2181" {
		t.Fatalf("unexpected servers: %v", servers)
	}
}
