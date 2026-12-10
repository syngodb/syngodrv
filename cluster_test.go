package syngodrv

import (
	"context"
	"io"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/syngodb/syngodrv/wire"
)

// bare is a client made by hand for a test that looks inside one: a pool of that many places,
// one place to keep its connections at, and nothing kept of a cluster.
func bare(pool int) *Client {
	return &Client{slots: make(chan struct{}, pool), places: []*place{{given: true}}, pos: newPosition()}
}

// The cluster of these tests, and another.
var (
	testCluster    = []byte("the cluster 16 b")
	testGeneration = []byte("generation one..")
	otherCluster   = []byte("another cluster!")
)

// asked is a request as a scripted node read it.
type asked struct {
	op       wire.Op
	database string
	position []byte
	willDo   uint32
	again    bool
}

// node is a scripted node of a cluster: a listener on this machine that speaks the protocol by
// hand, and says what the test has it say.
type node struct {
	t    *testing.T
	name string
	l    net.Listener

	mu sync.Mutex
	// welcome makes the welcome for a hello, or the error the hello is refused with.
	welcome func(hello *wire.Hello) (wire.Welcome, *wire.Error)
	// serve answers a request: it fills resp, which is "done" when it does nothing.
	serve func(req *wire.Request, resp *wire.Response)
	// hellos and requests are what came, in order.
	hellos   []wire.Hello
	requests []asked
	conns    []net.Conn
	// muted says the node answers nothing: see mute.
	muted atomic.Bool
	// leaving says the node says, beside the refusal of a hello, that it takes no new session.
	leaving atomic.Bool
}

// mute has the node answer nothing from here, and end nothing: its listener takes connections
// and its sessions read on, as the far end of a machine that lost its power, of a cut cable or
// of a firewall that drops looks to a client. A session that met the silence stays silent;
// with false, the sessions that come after are served again.
func (n *node) mute(is bool) { n.muted.Store(is) }

// silent reads whatever comes on a connection and says nothing, until the far end gives up.
func (n *node) silent(conn net.Conn) bool {
	if !n.muted.Load() {
		return false
	}
	_, _ = io.Copy(io.Discard, conn)
	return true
}

// address is where the node listens, as a node states it.
func (n *node) address() string { return n.l.Addr().String() }

// start starts a scripted node that welcomes as a node of the test's cluster.
func start(t *testing.T, name string) *node {
	t.Helper()
	n := &node{t: t, name: name, l: listen10D(t)}
	go n.accept(n.l)
	return n
}

func (n *node) accept(l net.Listener) {
	for {
		conn, err := l.Accept()
		if err != nil {
			return
		}
		n.mu.Lock()
		n.conns = append(n.conns, conn)
		n.mu.Unlock()
		go n.session(conn)
	}
}

func (n *node) session(conn net.Conn) {
	defer conn.Close()
	in := wire.NewReader(conn)
	kind, _, payload, err := in.Next()
	var hello wire.Hello
	if err != nil || kind != wire.KindHello || !hello.Decode(payload) {
		return
	}
	if n.silent(conn) {
		return
	}
	n.mu.Lock()
	n.hellos = append(n.hellos, hello)
	welcome := n.welcome
	n.mu.Unlock()
	w := wire.Welcome{Protocol: 1, ServerVersion: "test", Role: wire.RoleAdmin, MaxFrame: wire.MaxFrame, MaxMessage: 16 << 20, MaxCursors: 8,
		Cluster: testCluster, Generation: testGeneration, GenerationNumber: 1, NodeName: n.name, Versions: []byte{1}}
	if welcome != nil {
		made, refused := welcome(&hello)
		if refused != nil {
			_ = say10D(conn, 0, wire.Response{Result: wire.ResultError, Error: *refused, Draining: n.leaving.Load()})
			return
		}
		w = made
	}
	if wire.Send(conn, wire.LoginFrame, wire.KindWelcome, 0, w.Append(wire.Begin(nil))) != nil {
		return
	}
	in.Limits(wire.MaxFrame, 64<<20)
	for {
		kind, number, payload, err := in.Next()
		if err != nil || kind != wire.KindRequest {
			return
		}
		var req wire.Request
		if !req.Decode(payload) || n.silent(conn) {
			return
		}
		n.mu.Lock()
		n.requests = append(n.requests, asked{op: req.Op, database: req.Database, position: append([]byte(nil), req.Position...), willDo: req.WillDo, again: req.Again})
		serve := n.serve
		n.mu.Unlock()
		resp := wire.Response{Result: wire.ResultDone}
		if req.Op == wire.OpGet {
			resp = wire.Response{Result: wire.ResultDocument, Document: wire.Document{ID: req.Get.ID, JSON: []byte(`{"_id":"` + req.Get.ID + `","by":"` + n.name + `"}`)}}
		}
		switch req.Op {
		case wire.OpPut:
			resp = wire.Response{Result: wire.ResultStored, Stored: []string{"a"}}
		case wire.OpExists:
			resp = wire.Response{Result: wire.ResultFound}
		case wire.OpCollections:
			resp = wire.Response{Result: wire.ResultNames, Names: []string{"things"}}
		}
		if serve != nil {
			serve(&req, &resp)
		}
		if say10D(conn, number, resp) != nil {
			return
		}
	}
}

// stop has the node answer nobody any more: it listens no longer, and its connections end.
func (n *node) stop() {
	_ = n.l.Close()
	n.mu.Lock()
	defer n.mu.Unlock()
	for _, conn := range n.conns {
		_ = conn.Close()
	}
	n.conns = nil
}

// hangUp ends the node's connections and goes on listening: a server that closed its sessions.
func (n *node) hangUp() {
	n.mu.Lock()
	defer n.mu.Unlock()
	for _, conn := range n.conns {
		_ = conn.Close()
	}
	n.conns = nil
}

// seen is how many requests of a kind the node read, and the last of them.
func (n *node) seen(op wire.Op) (count int, last asked) {
	n.mu.Lock()
	defer n.mu.Unlock()
	for _, r := range n.requests {
		if r.op == op {
			count, last = count+1, r
		}
	}
	return count, last
}

func (n *node) hello(i int) wire.Hello {
	n.mu.Lock()
	defer n.mu.Unlock()
	if i < 0 {
		i += len(n.hellos)
	}
	if i < 0 || i >= len(n.hellos) {
		n.t.Fatalf("node %s read %d hellos", n.name, len(n.hellos))
	}
	return n.hellos[i]
}

func (n *node) script(welcome func(hello *wire.Hello) (wire.Welcome, *wire.Error), serve func(req *wire.Request, resp *wire.Response)) {
	n.mu.Lock()
	defer n.mu.Unlock()
	if welcome != nil {
		n.welcome = welcome
	}
	if serve != nil {
		n.serve = serve
	}
}

// crowd is scripted nodes of one cluster, each of which tells of all of them.
type crowd struct {
	t        *testing.T
	nodes    map[string]*node
	order    []string
	revision uint64
	// own is the entry of the cluster's own group a welcome gives.
	own []entry
	// idle is the idle time a welcome states, in seconds.
	idle uint32
}

func cluster3(t *testing.T, names ...string) *crowd {
	t.Helper()
	cr := &crowd{t: t, nodes: map[string]*node{}, order: names, revision: 3, own: []entry{of("own", 2, 10, noTime)}}
	for _, name := range names {
		n := start(t, name)
		cr.nodes[name] = n
		n.script(func(*wire.Hello) (wire.Welcome, *wire.Error) { return cr.welcome(n), nil }, nil)
	}
	return cr
}

// list is the nodes as a node tells them.
func (cr *crowd) list() wire.NodeList {
	list := wire.NodeList{Revision: cr.revision}
	for _, name := range cr.order {
		list.Nodes = append(list.Nodes, wire.Node{Name: name, Address: cr.nodes[name].address()})
	}
	return list
}

func (cr *crowd) welcome(n *node) wire.Welcome {
	return wire.Welcome{Protocol: 1, ServerVersion: "test", Role: wire.RoleAdmin, MaxFrame: wire.MaxFrame, MaxMessage: 16 << 20, MaxCursors: 8,
		IdleSeconds: cr.idle, Cluster: testCluster, Generation: testGeneration, GenerationNumber: 1, NodeName: n.name, Versions: []byte{1},
		Nodes: cr.list(), Position: written(0, cr.own, nil)}
}

// client connects to the nodes named, as a program that was given their addresses.
func (cr *crowd) client(options []Option, given ...string) (*Client, error) {
	cr.t.Helper()
	addr := "syngodb://"
	for i, name := range given {
		if i > 0 {
			addr += ","
		}
		addr += cr.nodes[name].address()
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	c, err := Connect(ctx, addr, append([]Option{Login("ann", "a password")}, options...)...)
	if c != nil {
		cr.t.Cleanup(func() { _ = c.Close() })
	}
	return c, err
}

// named are the places a client holds, by the names of their nodes, and which were given.
func named(c *Client) (names map[string]bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	names = map[string]bool{}
	for _, p := range c.places {
		names[p.name] = p.given
	}
	return names
}

func short(t *testing.T) context.Context {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	t.Cleanup(cancel)
	return ctx
}
