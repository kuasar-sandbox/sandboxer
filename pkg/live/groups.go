package live

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"sync"
	"time"

	"github.com/kuasar-sandbox/accelerator/pkg/manifest"
)

// SourceSet fixes exact local routing aliases and owns their connection groups.
// Its lifetime includes dependency enumeration; zero active registrations do
// not close a data FD. files are borrowed and indexed by run's FD number (or
// by an already validated SDK mapping), never persisted by this package.
type SourceSet struct {
	pin     io.Closer
	release sync.Once
	aliases map[string]*Group
	groups  []*Group
	cancel  context.CancelFunc
}

type Group struct {
	ctx        context.Context
	cancel     context.CancelFunc
	key        [32]byte
	endpoint   Endpoint
	mu         sync.Mutex
	connecting chan struct{}
	current    *Session
	sessions   []*Session
	scope      *[32]byte
	fd         net.Conn
	err        error
	closed     bool
	dial       func(context.Context) (net.Conn, error)
}

// NewVerifiedDialGroup is used for a protected local holder whose dialer checks
// directory, process generation and Unix peer evidence before authentication.
func NewVerifiedDialGroup(ctx context.Context, key [32]byte, expected [32]byte, dial func(context.Context) (net.Conn, error)) *Group {
	life, cancel := context.WithCancel(ctx)
	return &Group{ctx: life, cancel: cancel, key: key, scope: &expected, dial: dial}
}

func NewSourceSet(ctx context.Context, key [32]byte, inputs []Input, files map[int]*os.File) (*SourceSet, error) {
	life, cancel := context.WithCancel(ctx)
	set := &SourceSet{aliases: map[string]*Group{}, cancel: cancel}
	byEndpoint := map[string]*Group{}
	var descriptors []*os.File
	var fdGroups []*Group
	for _, input := range inputs {
		if input.Source != "" && !manifest.ValidLiveSourceName(input.Source) {
			set.Close()
			return nil, fmt.Errorf("live: invalid source name %q", input.Source)
		}
		normalized, err := ParseEndpoint(input.Endpoint.String())
		if err != nil {
			set.Close()
			return nil, err
		}
		input.Endpoint = normalized
		if _, exists := set.aliases[input.Source]; exists {
			set.Close()
			return nil, fmt.Errorf("live: duplicate source %q", input.Source)
		}
		keyName, err := input.Endpoint.GroupKey()
		if err != nil {
			set.Close()
			return nil, err
		}
		if keyName == "" {
			set.Close()
			return nil, errors.New("live: missing endpoint")
		}
		group := byEndpoint[keyName]
		if group == nil {
			groupLife, groupCancel := context.WithCancel(life)
			group = &Group{ctx: groupLife, cancel: groupCancel, key: key, endpoint: input.Endpoint}
			byEndpoint[keyName] = group
			set.groups = append(set.groups, group)
			if input.Endpoint.Network == "fd" {
				file := files[input.Endpoint.FD]
				if file == nil {
					set.Close()
					return nil, fmt.Errorf("live: source %q has no FD %d", input.Source, input.Endpoint.FD)
				}
				descriptors = append(descriptors, file)
				fdGroups = append(fdGroups, group)
			}
		}
		set.aliases[input.Source] = group
	}
	connections, err := AcquireFDs(descriptors)
	if err != nil {
		set.Close()
		return nil, err
	}
	for i, conn := range connections {
		fdGroups[i].fd = conn
	}
	return set, nil
}

func (s *SourceSet) Group(name string) (*Group, error) {
	if s != nil {
		if group := s.aliases[name]; group != nil {
			return group, nil
		}
	}
	if name == "" {
		name = "<default>"
	}
	return nil, fmt.Errorf("live: no binding for source %q", name)
}

// HoldUntilClosed attaches the binding pin before any source is opened.
func (s *SourceSet) HoldUntilClosed(pin io.Closer) { s.pin = pin }

func (s *SourceSet) Close() error {
	if s == nil {
		return nil
	}
	s.cancel()
	var err error
	for _, group := range s.groups {
		err = errors.Join(err, group.Close())
	}
	s.release.Do(func() {
		if s.pin != nil {
			err = errors.Join(err, s.pin.Close())
		}
	})
	return err
}

// ExpectScope installs trusted binding evidence before a first connection. An
// existing authenticated commitment cannot be replaced by a caller or a peer.
func (g *Group) ExpectScope(scope [32]byte) error {
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.scope != nil && *g.scope != scope {
		return ErrScopeChanged
	}
	if g.connecting != nil {
		return errors.New("live: scope must be fixed before connection starts")
	}
	g.scope = &scope
	return nil
}

func (g *Group) Scope() ([32]byte, bool) {
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.scope == nil {
		return [32]byte{}, false
	}
	return *g.scope, true
}

func (g *Group) Connected() bool {
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.current == nil {
		return false
	}
	state := g.current.conn.State()
	return !state.Closed && !state.Closing && g.current.ctx.Err() == nil
}

// ReplaceFD authenticates a fresh socket for an already fixed binding. It
// neither changes the source scope nor creates a second receiving writer.
// Existing accepted GOAWAY streams retain their old connection until drained.
func (g *Group) ReplaceFD(ctx context.Context, file *os.File) error {
	connections, err := AcquireFDs([]*os.File{file})
	if err != nil {
		return err
	}
	conn := connections[0]
	return g.ReplaceConnection(ctx, Endpoint{Network: "fd"}, conn)
}

// ReplaceConnection consumes a previously acquired connection. Batch callers
// reserve all FD cookies before invoking it for any member. The old immutable
// authentication scope remains authoritative across transport changes.
func (g *Group) ReplaceConnection(ctx context.Context, endpoint Endpoint, conn net.Conn) error {
	g.mu.Lock()
	if g.closed || g.scope == nil || g.connecting != nil ||
		(g.current != nil && !g.current.conn.State().Closed && !g.current.conn.State().Closing && g.current.ctx.Err() == nil) {
		g.mu.Unlock()
		conn.Close()
		return errors.New("live: replacement FD requires an inactive authenticated FD binding")
	}
	expected := *g.scope
	g.connecting = make(chan struct{})
	g.mu.Unlock()
	stop := context.AfterFunc(ctx, func() { _ = conn.Close() })
	var session *Session
	var err error
	if err = ctx.Err(); err == nil {
		session, err = NewSession(g.ctx, conn, g.key, &expected)
	} else {
		conn.Close()
	}
	stop()
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.closed || ctx.Err() != nil {
		if session != nil {
			session.Close()
		}
		err = errors.Join(err, ErrNewConnection, ctx.Err())
	} else if err == nil {
		g.endpoint = endpoint
		g.inheritLayouts(session)
		g.current, g.err = session, nil
		g.sessions = append(g.sessions, session)
	}
	close(g.connecting)
	g.connecting = nil
	return err
}

// The replacement has already authenticated the same scope. Seed its
// logical sources before any alias can register a competing layout. The
// first registration on this connection must still verify each META.
func (g *Group) inheritLayouts(next *Session) {
	if len(g.sessions) == 0 {
		return
	}
	old := g.sessions[len(g.sessions)-1]
	old.mu.Lock()
	defer old.mu.Unlock()
	for ref, src := range old.sources {
		if src.verified && src.ranges != nil {
			next.sources[ref] = &Source{session: next, ref: ref, metadata: src.metadata, ranges: src.ranges, verified: true, fatal: src.fatal}
		}
	}
}

// Session coalesces concurrent first use and reconnects across all aliases.
// Cancellation of one waiter does not cancel another alias's connection.
func (g *Group) Session(ctx context.Context) (*Session, error) {
	for {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		g.mu.Lock()
		if g.closed {
			g.mu.Unlock()
			return nil, ErrNewConnection
		}
		if current := g.current; current != nil {
			state := current.conn.State()
			if !state.Closed && !state.Closing && current.ctx.Err() == nil {
				g.mu.Unlock()
				return current, nil
			}
			g.current = nil
		}
		if g.err != nil {
			err := g.err
			g.mu.Unlock()
			return nil, err
		}
		if g.connecting == nil {
			g.connecting = make(chan struct{})
			go g.connect()
		}
		done := g.connecting
		g.mu.Unlock()
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-g.ctx.Done():
			return nil, ErrNewConnection
		case <-done:
		}
	}
}

func (g *Group) connect() {
	g.mu.Lock()
	expected := g.scope
	fd := g.fd
	g.fd = nil
	g.mu.Unlock()
	var session *Session
	var err error
	if g.endpoint.Network == "fd" {
		if fd == nil {
			err = ErrNewConnection
		} else {
			session, err = NewSession(g.ctx, fd, g.key, expected)
		}
	} else {
		for _, delay := range []time.Duration{0, 100 * time.Millisecond, 500 * time.Millisecond} {
			if delay != 0 {
				timer := time.NewTimer(delay)
				select {
				case <-g.ctx.Done():
					timer.Stop()
					err = g.ctx.Err()
				case <-timer.C:
				}
			}
			if g.ctx.Err() != nil {
				err = g.ctx.Err()
				break
			}
			var conn net.Conn
			if g.dial != nil {
				conn, err = g.dial(g.ctx)
			} else {
				conn, err = (&net.Dialer{}).DialContext(g.ctx, g.endpoint.Network, g.endpoint.Address)
			}
			if err == nil {
				session, err = NewSession(g.ctx, conn, g.key, expected)
			}
			if err == nil || errors.Is(err, ErrScopeChanged) || errors.Is(err, ErrAuthentication) {
				break
			}
		}
	}
	g.mu.Lock()
	if g.closed {
		if session != nil {
			_ = session.Close()
		}
		err = ErrNewConnection
	} else if err == nil {
		scope := session.Scope()
		g.scope = &scope
		g.inheritLayouts(session)
		g.current = session
		kept := g.sessions[:0]
		for _, old := range g.sessions {
			if !old.conn.State().Closed {
				kept = append(kept, old)
			}
		}
		g.sessions = append(kept, session)
	}
	g.err = err
	done := g.connecting
	g.connecting = nil
	close(done)
	g.mu.Unlock()
}

func (g *Group) Close() error {
	g.cancel()
	g.mu.Lock()
	g.closed = true
	fd := g.fd
	g.fd = nil
	sessions := append([]*Session(nil), g.sessions...)
	connecting := g.connecting
	g.mu.Unlock()
	var err error
	if fd != nil {
		err = fd.Close()
	}
	for _, s := range sessions {
		err = errors.Join(err, s.Close())
	}
	if connecting != nil {
		<-connecting
	}
	return err
}
