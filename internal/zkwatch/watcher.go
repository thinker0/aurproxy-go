package zkwatch

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math/rand/v2"
	"path"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/go-zookeeper/zk"
)

// Client abstracts the subset of *zk.Conn needed by Watcher for testability.
type Client interface {
	ExistsW(path string) (bool, *zk.Stat, <-chan zk.Event, error)
	ChildrenW(path string) ([]string, *zk.Stat, <-chan zk.Event, error)
	Get(path string) ([]byte, *zk.Stat, error)
	SessionEvents() (<-chan zk.Event, func())
	Chroot() string
	Close()
}

type realClient struct {
	conn   *zk.Conn
	chroot string

	mu          sync.Mutex
	subscribers map[int]chan zk.Event
	nextID      int
	done        chan struct{}
	closeOnce   sync.Once
}

func dialRealClient(ctx context.Context, servers []string, chroot string, sessionTimeout time.Duration, logger *slog.Logger) (*realClient, error) {
	shuffled := make([]string, len(servers))
	copy(shuffled, servers)
	rand.Shuffle(len(shuffled), func(i, j int) { shuffled[i], shuffled[j] = shuffled[j], shuffled[i] })

	conn, events, err := zk.Connect(shuffled, sessionTimeout, zk.WithLogger(zkSlogAdapter{logger: logger}))
	if err != nil {
		return nil, err
	}

	connectTimer := time.NewTimer(sessionTimeout)
	defer connectTimer.Stop()
	connected := false
	for !connected {
		select {
		case <-ctx.Done():
			conn.Close()
			return nil, ctx.Err()
		case ev, ok := <-events:
			if !ok {
				conn.Close()
				return nil, errors.New("zk event channel closed before connecting")
			}
			if ev.State == zk.StateHasSession {
				connected = true
			}
		case <-connectTimer.C:
			conn.Close()
			return nil, fmt.Errorf("timed out connecting to ZooKeeper %v", servers)
		}
	}

	rc := &realClient{
		conn:        conn,
		chroot:      chroot,
		subscribers: make(map[int]chan zk.Event),
		done:        make(chan struct{}),
	}
	go rc.broadcastLoop(events)
	return rc, nil
}

func (c *realClient) broadcastLoop(events <-chan zk.Event) {
	for {
		select {
		case <-c.done:
			return
		case ev, ok := <-events:
			if !ok {
				return
			}
			c.mu.Lock()
			for _, ch := range c.subscribers {
				select {
				case ch <- ev:
				default:
					if ev.State == zk.StateExpired {
						select {
						case <-ch:
						default:
						}
						select {
						case ch <- ev:
						default:
						}
					}
				}
			}
			c.mu.Unlock()
		}
	}
}

func (c *realClient) Chroot() string { return c.chroot }

func (c *realClient) ExistsW(p string) (bool, *zk.Stat, <-chan zk.Event, error) {
	return c.conn.ExistsW(p)
}

func (c *realClient) ChildrenW(p string) ([]string, *zk.Stat, <-chan zk.Event, error) {
	return c.conn.ChildrenW(p)
}

func (c *realClient) Get(p string) ([]byte, *zk.Stat, error) {
	return c.conn.Get(p)
}

func (c *realClient) SessionEvents() (<-chan zk.Event, func()) {
	ch := make(chan zk.Event, 8)
	c.mu.Lock()
	id := c.nextID
	c.nextID++
	c.subscribers[id] = ch
	c.mu.Unlock()
	return ch, func() {
		c.mu.Lock()
		delete(c.subscribers, id)
		c.mu.Unlock()
	}
}

func (c *realClient) Close() {
	c.closeOnce.Do(func() {
		close(c.done)
		c.conn.Close()
	})
}

type zkSlogAdapter struct {
	logger *slog.Logger
}

func (a zkSlogAdapter) Printf(format string, args ...any) {
	if a.logger != nil {
		a.logger.Debug(fmt.Sprintf(format, args...), "component", "zk")
	}
}

// Pool manages shared ZooKeeper connections keyed by normalized server list + chroot.
type Pool struct {
	mu             sync.Mutex
	closed         bool
	clients        map[string]Client
	sessionTimeout time.Duration
	logger         *slog.Logger
	dialFn         func(ctx context.Context, servers []string, chroot string, timeout time.Duration, logger *slog.Logger) (Client, error)
}

// NewPool creates a new ZK connection Pool.
func NewPool(sessionTimeout time.Duration, logger *slog.Logger) *Pool {
	if sessionTimeout <= 0 {
		sessionTimeout = 30 * time.Second
	}
	if logger == nil {
		logger = slog.Default()
	}
	return &Pool{
		clients:        make(map[string]Client),
		sessionTimeout: sessionTimeout,
		logger:         logger,
		dialFn: func(ctx context.Context, servers []string, chroot string, timeout time.Duration, l *slog.Logger) (Client, error) {
			return dialRealClient(ctx, servers, chroot, timeout, l)
		},
	}
}

// Get returns a shared Client for zkServers (comma-delimited host:port list with optional Kazoo-style /chroot).
func (p *Pool) Get(ctx context.Context, zkServers string) (Client, error) {
	servers, chroot := parseServerList(zkServers)
	if len(servers) == 0 {
		return nil, errors.New("empty zk_servers")
	}
	key := strings.Join(servers, ",") + chroot

	p.mu.Lock()
	if p.closed {
		p.mu.Unlock()
		return nil, errors.New("zk pool is closed")
	}
	if c, ok := p.clients[key]; ok {
		p.mu.Unlock()
		return c, nil
	}
	p.mu.Unlock()

	dialed, err := p.dialFn(ctx, servers, chroot, p.sessionTimeout, p.logger)
	if err != nil {
		return nil, err
	}

	p.mu.Lock()
	if p.closed {
		p.mu.Unlock()
		dialed.Close()
		return nil, errors.New("zk pool closed during dial")
	}
	if existing, ok := p.clients[key]; ok {
		p.mu.Unlock()
		dialed.Close()
		return existing, nil
	}
	p.clients[key] = dialed
	p.mu.Unlock()
	return dialed, nil
}

// CloseAll cleanly closes every pooled ZooKeeper client and rejects future Get calls.
func (p *Pool) CloseAll() {
	p.mu.Lock()
	p.closed = true
	clients := make([]Client, 0, len(p.clients))
	for k, c := range p.clients {
		clients = append(clients, c)
		delete(p.clients, k)
	}
	p.mu.Unlock()

	for _, c := range clients {
		c.Close()
	}
}

// parseServerList splits "h1:2181,h2:2181/chroot" into sorted hosts and optional chroot path.
func parseServerList(raw string) ([]string, string) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return nil, ""
	}
	var chroot string
	if slashIdx := strings.IndexByte(trimmed, '/'); slashIdx >= 0 {
		chroot = strings.TrimRight(path.Clean("/"+trimmed[slashIdx:]), "/")
		trimmed = trimmed[:slashIdx]
	}
	parts := strings.Split(trimmed, ",")
	out := make([]string, 0, len(parts))
	for _, s := range parts {
		if h := strings.TrimSpace(s); h != "" {
			out = append(out, h)
		}
	}
	sort.Strings(out)
	return out, chroot
}

// WatcherConfig configures a single-goroutine ZooKeeper path watcher.
type WatcherConfig struct {
	Client         Client
	Path           string
	Filter         func(child string) bool
	Parse          func(child string, data []byte) (any, error)
	OnJoin         func(child string, member any)
	OnLeave        func(child string, member any)
	OnReset        func()
	OnWatchBegin   func()
	OnWatchRestart func()
	OnParseError   func(child string, err error)
	OnError        func(err error)
	RetryInterval  time.Duration
	MaxRetryDelay  time.Duration
	Logger         *slog.Logger
}

// Watcher monitors a ZK parent path (even before creation), emits serialized OnJoin/OnLeave
// events for its children, and recovers from parent deletion and session expiry.
type Watcher struct {
	cfg         WatcherConfig
	watchPath   string
	lifecycleMu sync.Mutex
	mu          sync.Mutex
	members     map[string]any
	cancel      context.CancelFunc
	done        chan struct{}
}

// NewWatcher creates a Watcher (call Start to begin watching).
func NewWatcher(cfg WatcherConfig) *Watcher {
	if cfg.Filter == nil {
		cfg.Filter = func(string) bool { return true }
	}
	if cfg.RetryInterval <= 0 {
		cfg.RetryInterval = 500 * time.Millisecond
	}
	if cfg.MaxRetryDelay <= 0 {
		cfg.MaxRetryDelay = 30 * time.Second
	}
	if cfg.Logger == nil {
		cfg.Logger = slog.Default()
	}
	cleanSub := path.Clean("/" + cfg.Path)
	fullPath := cleanSub
	if cfg.Client != nil && cfg.Client.Chroot() != "" {
		fullPath = path.Join(cfg.Client.Chroot(), cleanSub)
	}
	return &Watcher{
		cfg:       cfg,
		watchPath: fullPath,
		members:   make(map[string]any),
	}
}

// Start performs an initial synchronous snapshot and launches the background watch actor goroutine.
// Returns an error if the initial ZooKeeper lookup or child Get fails; a non-existent path
// is NOT an error and enters wait-for-create mode.
func (w *Watcher) Start(ctx context.Context) error {
	if w.cfg.Client == nil {
		return errors.New("zkwatch: Client is nil")
	}
	if w.cfg.Parse == nil {
		return errors.New("zkwatch: Parse callback is nil")
	}

	w.lifecycleMu.Lock()
	defer w.lifecycleMu.Unlock()

	w.stopLocked()

	runCtx, cancel := context.WithCancel(ctx)
	done := make(chan struct{})

	w.mu.Lock()
	w.cancel = cancel
	w.done = done
	w.mu.Unlock()

	initialErrCh := make(chan error, 1)
	go func() {
		defer close(done)
		w.loop(runCtx, initialErrCh)
	}()

	select {
	case err := <-initialErrCh:
		if err != nil {
			w.stopLocked()
			return err
		}
		return nil
	case <-runCtx.Done():
		w.stopLocked()
		return runCtx.Err()
	}
}

// Stop stops the background watcher goroutine and clears cached members.
func (w *Watcher) Stop() {
	w.lifecycleMu.Lock()
	defer w.lifecycleMu.Unlock()
	w.stopLocked()
}

func (w *Watcher) stopLocked() {
	w.mu.Lock()
	cancel := w.cancel
	done := w.done
	w.cancel = nil
	w.done = nil
	w.mu.Unlock()

	if cancel != nil {
		cancel()
	}
	if done != nil {
		<-done
	}
	w.clearAllMembers()
}

func (w *Watcher) loop(ctx context.Context, initialErrCh chan<- error) {
	sessionCh, unsub := w.cfg.Client.SessionEvents()
	defer unsub()

	readySent := false
	signalInitial := func(err error) {
		if !readySent {
			readySent = true
			initialErrCh <- err
		}
	}
	defer func() {
		if !readySent {
			signalInitial(ctx.Err())
		}
	}()

	watching := false
	backoff := w.cfg.RetryInterval

	for {
		if ctx.Err() != nil {
			return
		}

		// Go directly to ChildrenW to avoid leaking an unused ExistsW watch when the path exists.
		children, _, childrenCh, err := w.cfg.Client.ChildrenW(w.watchPath)
		if err != nil {
			if errors.Is(err, zk.ErrNoNode) {
				// Always clear stale members (even after StateExpired when watching==false).
				w.clearAllMembers()
				if watching {
					watching = false
					w.onRestart()
				}
				exists, _, existsCh, exErr := w.cfg.Client.ExistsW(w.watchPath)
				if exErr != nil {
					w.reportError(exErr)
					if !readySent {
						signalInitial(fmt.Errorf("initial zk ExistsW(%s) failed: %w", w.watchPath, exErr))
						return
					}
					if !sleepContext(ctx, jittered(backoff)) {
						return
					}
					backoff = nextBackoff(backoff, w.cfg.MaxRetryDelay)
					continue
				}
				backoff = w.cfg.RetryInterval
				if exists {
					// Created between ChildrenW and ExistsW; loop immediately to watch children.
					continue
				}
				w.cfg.Logger.Warn("zk path does not exist, waiting for creation", "path", w.watchPath)
				signalInitial(nil)
				if !w.waitForEvent(ctx, existsCh, sessionCh, &watching, nil) {
					return
				}
				continue
			}

			w.reportError(err)
			if !readySent {
				signalInitial(fmt.Errorf("initial zk ChildrenW(%s) failed: %w", w.watchPath, err))
				return
			}
			if !sleepContext(ctx, jittered(backoff)) {
				return
			}
			backoff = nextBackoff(backoff, w.cfg.MaxRetryDelay)
			continue
		}

		backoff = w.cfg.RetryInterval
		if !watching {
			watching = true
			if w.cfg.OnWatchBegin != nil {
				w.cfg.OnWatchBegin()
			}
		}

		failedKeys, firstGetErr := w.reconcileChildren(ctx, children)
		if !readySent {
			if firstGetErr != nil {
				signalInitial(fmt.Errorf("initial zk child Get(%s) failed: %w", w.watchPath, firstGetErr))
				return
			}
			signalInitial(nil)
		}

		// Wait on childrenCh while retrying any transient failed child Gets without leaking ChildrenW watches.
		if !w.waitForEvent(ctx, childrenCh, sessionCh, &watching, failedKeys) {
			return
		}
	}
}

// waitForEvent blocks until watchCh fires, the session expires, or ctx is cancelled.
// If retryKeys is non-empty, retries ONLY those child Get() calls with backoff while keeping
// watchCh armed (preventing leaked ChildrenW registrations).
func (w *Watcher) waitForEvent(ctx context.Context, watchCh <-chan zk.Event, sessionCh <-chan zk.Event, watching *bool, retryKeys []string) bool {
	backoff := w.cfg.RetryInterval
	var retryTimer *time.Timer
	var retryC <-chan time.Time
	if len(retryKeys) > 0 {
		retryTimer = time.NewTimer(jittered(backoff))
		retryC = retryTimer.C
		defer retryTimer.Stop()
	}

	for {
		select {
		case <-ctx.Done():
			return false
		case <-retryC:
			remaining := w.retryFailedKeys(ctx, retryKeys)
			retryKeys = remaining
			if len(retryKeys) == 0 {
				retryC = nil
			} else {
				backoff = nextBackoff(backoff, w.cfg.MaxRetryDelay)
				retryTimer.Reset(jittered(backoff))
			}
		case ev, ok := <-watchCh:
			if !ok {
				if *watching {
					*watching = false
					w.onRestart()
				}
				return sleepContext(ctx, jittered(w.cfg.RetryInterval))
			}
			if ev.Type == zk.EventNodeDeleted {
				w.clearAllMembers()
				if *watching {
					*watching = false
					w.onRestart()
				}
			} else if ev.State == zk.StateExpired {
				if *watching {
					*watching = false
					w.onRestart()
				}
			}
			return true
		case ev, ok := <-sessionCh:
			if !ok {
				sessionCh = nil
				continue
			}
			if ev.State == zk.StateExpired {
				if *watching {
					*watching = false
					w.onRestart()
				}
				return true
			}
		}
	}
}

func (w *Watcher) reconcileChildren(ctx context.Context, children []string) (failedKeys []string, firstErr error) {
	desired := make(map[string]struct{}, len(children))
	for _, c := range children {
		if w.cfg.Filter(c) {
			desired[c] = struct{}{}
		}
	}

	w.mu.Lock()
	var removedKeys []string
	removedMap := make(map[string]any)
	for k, m := range w.members {
		if _, ok := desired[k]; !ok {
			removedKeys = append(removedKeys, k)
			removedMap[k] = m
			delete(w.members, k)
		}
	}
	var newKeys []string
	for k := range desired {
		if _, exists := w.members[k]; !exists {
			newKeys = append(newKeys, k)
		}
	}
	w.mu.Unlock()

	sort.Sort(sort.Reverse(sort.StringSlice(removedKeys)))
	sort.Strings(newKeys)

	for _, k := range removedKeys {
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		if w.cfg.OnLeave != nil {
			w.cfg.OnLeave(k, removedMap[k])
		}
	}

	for _, k := range newKeys {
		if ctx.Err() != nil {
			return failedKeys, ctx.Err()
		}
		if err := w.fetchAndJoin(k); err != nil {
			if firstErr == nil {
				firstErr = err
			}
			failedKeys = append(failedKeys, k)
		}
	}
	return failedKeys, firstErr
}

func (w *Watcher) retryFailedKeys(ctx context.Context, keys []string) []string {
	var remaining []string
	for _, k := range keys {
		if ctx.Err() != nil {
			return nil
		}
		if err := w.fetchAndJoin(k); err != nil {
			remaining = append(remaining, k)
		}
	}
	return remaining
}

func (w *Watcher) fetchAndJoin(k string) error {
	data, _, err := w.cfg.Client.Get(path.Join(w.watchPath, k))
	if err != nil {
		if errors.Is(err, zk.ErrNoNode) {
			return nil
		}
		w.reportError(err)
		return err
	}
	member, err := w.cfg.Parse(k, data)
	if err != nil {
		if w.cfg.OnParseError != nil {
			w.cfg.OnParseError(k, err)
		}
		w.cfg.Logger.Error("failed to parse zk member node", "path", w.watchPath, "node", k, "error", err)
		return nil // Do not retry permanent parse errors.
	}
	w.mu.Lock()
	w.members[k] = member
	w.mu.Unlock()
	if w.cfg.OnJoin != nil {
		w.cfg.OnJoin(k, member)
	}
	return nil
}

func (w *Watcher) clearAllMembers() {
	w.mu.Lock()
	if len(w.members) == 0 {
		w.mu.Unlock()
		return
	}
	keys := make([]string, 0, len(w.members))
	snapshot := make(map[string]any, len(w.members))
	for k, v := range w.members {
		keys = append(keys, k)
		snapshot[k] = v
		delete(w.members, k)
	}
	w.mu.Unlock()

	if w.cfg.OnReset != nil {
		w.cfg.OnReset()
		return
	}

	sort.Sort(sort.Reverse(sort.StringSlice(keys)))
	for _, k := range keys {
		if w.cfg.OnLeave != nil {
			w.cfg.OnLeave(k, snapshot[k])
		}
	}
}

func (w *Watcher) onRestart() {
	if w.cfg.OnWatchRestart != nil {
		w.cfg.OnWatchRestart()
	}
}

func (w *Watcher) reportError(err error) {
	if w.cfg.OnError != nil {
		w.cfg.OnError(err)
	}
	w.cfg.Logger.Error("zk watcher error", "path", w.watchPath, "error", err)
}

func nextBackoff(cur, max time.Duration) time.Duration {
	next := cur * 2
	if next > max {
		return max
	}
	return next
}

func jittered(d time.Duration) time.Duration {
	if d <= 0 {
		return 0
	}
	// +/- 20% jitter
	delta := int64(d) / 5
	if delta <= 0 {
		return d
	}
	return d - time.Duration(delta) + time.Duration(rand.Int64N(2*delta+1))
}

func sleepContext(ctx context.Context, d time.Duration) bool {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-t.C:
		return true
	}
}
