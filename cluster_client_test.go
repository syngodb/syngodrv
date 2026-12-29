package syngodrv

import (
	"bytes"
	"errors"
	"net"
	"strings"
	"testing"
	"time"

	"github.com/syngodb/syngo"
	"github.com/syngodb/syngodrv/wire"
)

// One address is enough (doc/protocol.md, "A driver keeps the list by itself"): the welcome of
// the one node a program named tells the client of every node, and when that node is gone
// the program's requests are served by another, with no error. The client says in every hello
// that it knows clusters; from the second on it shows the cluster and the generation it holds
// to, and the entry of the cluster's own group it was given.
func TestOneAddressIsEnoughForACluster(t *testing.T) {
	cr := cluster3(t, "a", "b", "c")
	c, err := cr.client(nil, "a")
	if err != nil {
		t.Fatal(err)
	}
	if got := named(c); len(got) != 3 || !got["a"] || got["b"] || got["c"] {
		t.Fatalf("given one address of three nodes, the client holds %v (true: given)", got)
	}
	first := cr.nodes["a"].hello(0)
	if first.Versions != "\x01" || first.Position != "" || first.Cluster != "" || first.Generation != "" {
		t.Fatalf("the first hello of a process says versions %q, position %x, cluster %q", first.Versions, first.Position, first.Cluster)
	}
	things := c.Database("data").Collection("things")
	if doc, err := things.Get(short(t), "x"); err != nil || !strings.Contains(string(doc.JSON()), `"by":"a"`) {
		t.Fatalf("a read at the node the program named: %v, %v", doc, err)
	}
	// The node the program named is gone: what the program asks is served by another.
	cr.nodes["a"].stop()
	for i := range 3 {
		doc, err := things.Get(short(t), "x")
		if err != nil || strings.Contains(string(doc.JSON()), `"by":"a"`) {
			t.Fatalf("read %d after the named node was gone: %v, %v", i, doc, err)
		}
	}
	if _, err := things.Put(short(t), map[string]any{"_id": "a"}); err != nil {
		t.Fatalf("a write after the named node was gone: %v", err)
	}
	var other *node
	for _, name := range []string{"b", "c"} {
		if n := cr.nodes[name]; len(n.hellos) > 0 {
			other = n
		}
	}
	if other == nil {
		t.Fatal("no other node was asked")
	}
	later := other.hello(-1)
	if later.Versions != "\x01" || later.Cluster != string(testCluster) || later.Generation != string(testGeneration) ||
		!bytes.Equal([]byte(later.Position), written(0, cr.own, nil)) {
		t.Fatalf("a later hello says versions %q, cluster %q, generation %q, position %x", later.Versions, later.Cluster, later.Generation, later.Position)
	}
	// The address the program gave is never given up: it is still a place, and is asked
	// again when the client next looks.
	if got := named(c); !got["a"] {
		t.Fatalf("the address the program gave was given up: %v", got)
	}
}

// The position (doc/protocol.md, "What a driver does with its position"): what a welcome and
// the answers give is sent whole with every request, at whichever node; a label a node says is
// ended is let go; an entry a node says was lost is let go, the program is shown the error,
// and the next request no longer carries it.
func TestTheClientSendsWhatItWasToldWithEveryRequest(t *testing.T) {
	cr := cluster3(t, "a", "b")
	c, err := cr.client(nil, "a")
	if err != nil {
		t.Fatal(err)
	}
	things := c.Database("data").Collection("things")
	wrote := of("data", 3, 40, 1000)
	cr.nodes["a"].script(nil, func(req *wire.Request, resp *wire.Response) {
		if req.Op == wire.OpPut {
			resp.Position = written(0, nil, []entry{wrote})
		}
	})
	if _, err := things.Get(short(t), "x"); err != nil {
		t.Fatal(err)
	}
	if _, last := cr.nodes["a"].seen(wire.OpGet); !bytes.Equal(last.position, written(0, cr.own, nil)) {
		t.Fatalf("after the welcome a request carries %x", last.position)
	}
	if _, err := things.Put(short(t), map[string]any{"_id": "a"}); err != nil {
		t.Fatal(err)
	}
	whole := written(0, cr.own, []entry{wrote})
	if _, err := things.Get(short(t), "x"); err != nil {
		t.Fatal(err)
	}
	if _, last := cr.nodes["a"].seen(wire.OpGet); !bytes.Equal(last.position, whole) {
		t.Fatalf("after a write was answered a request carries %x, and should carry %x", last.position, whole)
	}
	// At another node the same goes with the request.
	cr.nodes["a"].stop()
	if _, err := things.Get(short(t), "x"); err != nil {
		t.Fatal(err)
	}
	if _, last := cr.nodes["b"].seen(wire.OpGet); !bytes.Equal(last.position, whole) {
		t.Fatalf("at another node a request carries %x, and should carry %x", last.position, whole)
	}
	// A node says the entry was lost: the program sees the error, which says nothing was done,
	// and the client has let the entry go.
	cr.nodes["b"].script(nil, func(req *wire.Request, resp *wire.Response) {
		if req.Op == wire.OpPut && len(req.Position) > len(written(0, cr.own, nil)) {
			*resp = wire.Response{Result: wire.ResultError, Error: wire.Error{Code: wire.CodePositionLost, Message: "lost", Detail: wire.DetailLost,
				Lost: wire.LostPosition{Position: written(0, nil, []entry{wrote}), Database: "data"}}}
		}
	})
	if _, err := things.Put(short(t), map[string]any{"_id": "b"}); !errors.Is(err, ErrPositionLost) {
		t.Fatalf("a write whose position was lost: %v", err)
	}
	if _, err := things.Put(short(t), map[string]any{"_id": "b"}); err != nil {
		t.Fatalf("the write asked again, after the entry was let go: %v", err)
	}
	if _, last := cr.nodes["b"].seen(wire.OpPut); !bytes.Equal(last.position, written(0, cr.own, nil)) {
		t.Fatalf("after an entry was lost a request carries %x", last.position)
	}
	// A label that is ended is let go, and the entry that came with the word is kept.
	next := of("own two", 1, 1, noTime)
	cr.nodes["b"].script(nil, func(req *wire.Request, resp *wire.Response) {
		if req.Op == wire.OpGet {
			resp.Ended, resp.Position = [][]byte{cr.own[0].label[:]}, written(0, []entry{next}, nil)
		}
	})
	if _, err := things.Get(short(t), "x"); err != nil {
		t.Fatal(err)
	}
	if _, err := things.Exists(short(t), "x"); err != nil {
		t.Fatal(err)
	}
	if _, last := cr.nodes["b"].seen(wire.OpExists); !bytes.Equal(last.position, written(0, []entry{next}, nil)) {
		t.Fatalf("after a label was ended a request carries %x", last.position)
	}
}

// Going elsewhere (doc/protocol.md: "After NOT_FRESH or NO_MAJORITY a driver sends again, at
// another node, a request that only reads, whatever the error says of doing again, and
// anything else only as field 8 allows"). The program sees no error while a node serves, the
// node that sent the client away is not asked first again, each node is asked once at the
// most, and a write the node did not say may be sent again is not.
func TestTheClientGoesElsewhereWhenANodeSaysSo(t *testing.T) {
	for _, code := range []uint32{wire.CodeNotFresh, wire.CodeNoMajority} {
		cr := cluster3(t, "a", "b", "c")
		c, err := cr.client(nil, "a")
		if err != nil {
			t.Fatal(err)
		}
		things := c.Database("data").Collection("things")
		refuse := func(again uint32) func(req *wire.Request, resp *wire.Response) {
			return func(req *wire.Request, resp *wire.Response) {
				if req.Op != wire.OpNodes && req.Op != wire.OpPing {
					*resp = wire.Response{Result: wire.ResultError, Error: wire.Error{Code: code, Message: "behind", Again: again}}
				}
			}
		}
		is := ErrNotFresh
		if code == wire.CodeNoMajority {
			is = ErrNoMajority
		}
		// A read: asked of another node, whatever the error says of doing again.
		cr.nodes["a"].script(nil, refuse(0))
		doc, err := things.Get(short(t), "x")
		if err != nil || strings.Contains(string(doc.JSON()), `"by":"a"`) {
			t.Fatalf("code %d: a read a node sent away: %v, %v", code, doc, err)
		}
		// The node that sent the client away is not asked first again.
		gets, _ := cr.nodes["a"].seen(wire.OpGet)
		if _, err := things.Get(short(t), "x"); err != nil {
			t.Fatal(err)
		}
		if now, _ := cr.nodes["a"].seen(wire.OpGet); now != gets {
			t.Fatalf("code %d: the node that sent the client away was asked first again", code)
		}
		// A backup and an export only read: asked of another node too, from the node that
		// refuses them, which is asked first. ServedBy names the node that served them.
		for _, name := range []string{"b", "c"} {
			cr.nodes[name].script(nil, func(req *wire.Request, resp *wire.Response) {
				if req.Op == wire.OpBackup || req.Op == wire.OpExport {
					*resp = wire.Response{Result: wire.ResultStream, Stream: wire.Stream{Data: []byte("by " + name)}}
				}
			})
		}
		for i, op := range []wire.Op{wire.OpBackup, wire.OpExport} {
			c.mu.Lock()
			for _, p := range c.places {
				if p.aside = false; p.name == "a" {
					c.cl.preferred = p
				}
			}
			c.mu.Unlock()
			var got bytes.Buffer
			down := c.Backup
			if op == wire.OpExport {
				down = c.Export
			}
			by := "nobody"
			err := down(short(t), "data", &got, ServedBy(&by))
			if refusedAt, _ := cr.nodes["a"].seen(op); err != nil || refusedAt != 1 || !strings.HasPrefix(got.String(), "by ") {
				t.Fatalf("code %d: stream %d a node sent away, asked there %d times: %q, %v", code, i, refusedAt, got.String(), err)
			}
			if got.String() != "by "+by {
				t.Fatalf("code %d: stream %d was served by %q, and ServedBy says %q", code, i, got.String(), by)
			}
		}
		// A write: sent again elsewhere only where the node said it may be.
		for _, n := range cr.nodes {
			n.script(nil, refuse(0))
		}
		c.mu.Lock()
		for _, p := range c.places {
			p.aside = false
		}
		c.mu.Unlock()
		before := 0
		for _, n := range cr.nodes {
			count, _ := n.seen(wire.OpPut)
			before += count
		}
		if _, err := things.Put(short(t), map[string]any{"_id": "a"}); !errors.Is(err, is) {
			t.Fatalf("code %d: a write the node refused, and did not say may be sent again: %v", code, err)
		}
		after := 0
		for _, n := range cr.nodes {
			count, _ := n.seen(wire.OpPut)
			after += count
		}
		if after != before+1 {
			t.Fatalf("code %d: a write that may not be sent again was sent %d times", code, after-before)
		}
		// With the node's word, each node is asked once, and the program is shown the error
		// when none serves.
		for _, n := range cr.nodes {
			n.script(nil, refuse(wire.AgainRequest))
		}
		c.mu.Lock()
		for _, p := range c.places {
			p.aside = false
		}
		c.mu.Unlock()
		if _, err := things.Put(short(t), map[string]any{"_id": "a"}); !errors.Is(err, is) {
			t.Fatalf("code %d: a write every node refused: %v", code, err)
		}
		last := 0
		for _, n := range cr.nodes {
			count, _ := n.seen(wire.OpPut)
			last += count
		}
		if last != after+3 {
			t.Fatalf("code %d: a write that may be sent again was sent %d times to three nodes", code, last-after)
		}
		// One node serves again: the write is done there, with no error.
		cr.nodes["c"].script(nil, func(*wire.Request, *wire.Response) {})
		c.mu.Lock()
		for _, p := range c.places {
			p.aside = false
		}
		c.mu.Unlock()
		if _, err := things.Put(short(t), map[string]any{"_id": "a"}); err != nil {
			t.Fatalf("code %d: a write that one node serves: %v", code, err)
		}
		// A transaction that a node will not begin begins at a node that serves: the node
		// asked first here is one that refuses.
		c.mu.Lock()
		for _, p := range c.places {
			if p.aside = false; p.name == "a" {
				c.cl.preferred = p
			}
		}
		c.mu.Unlock()
		tx, err := c.Database("data").Begin(short(t))
		if err != nil {
			t.Fatalf("code %d: a transaction, with one node that serves: %v", code, err)
		}
		tx.Rollback()
		refusedAt, _ := cr.nodes["a"].seen(wire.OpBegin)
		if count, _ := cr.nodes["c"].seen(wire.OpBegin); count != 1 || refusedAt != 1 {
			t.Fatalf("code %d: the transaction was asked to begin %d times at a node that refuses, and began %d times at the node that serves", code, refusedAt, count)
		}
	}
}

// A client holds to the cluster and the generation it first met (doc/protocol.md): given two
// addresses that lead to two clusters, or to two generations of one, or to a cluster and a
// Server, it serves nothing and says which is which.
func TestAClientHoldsToTheClusterItFirstMet(t *testing.T) {
	for what, other := range map[string]func(w *wire.Welcome){
		"another cluster":    func(w *wire.Welcome) { w.Cluster = otherCluster },
		"another generation": func(w *wire.Welcome) { w.Generation, w.GenerationNumber = []byte("generation two.."), 2 },
		"a Server": func(w *wire.Welcome) {
			w.Cluster, w.Generation, w.GenerationNumber, w.Nodes, w.Position = nil, nil, 0, wire.NodeList{}, nil
		},
	} {
		cr := cluster3(t, "a", "z")
		z := cr.nodes["z"]
		z.script(func(*wire.Hello) (wire.Welcome, *wire.Error) {
			w := cr.welcome(z)
			other(&w)
			return w, nil
		}, nil)
		c, err := cr.client(nil, "a", "z")
		if !errors.Is(err, ErrOtherCluster) || c != nil {
			t.Fatalf("given a node of the cluster and %s: %v", what, err)
		}
		if !strings.Contains(err.Error(), "generation 1") || !strings.Contains(err.Error(), z.address()) && !strings.Contains(err.Error(), cr.nodes["a"].address()) {
			t.Errorf("%s: the error does not name both: %v", what, err)
		}
	}
	// One address, and the second cannot be reached: the first serves.
	cr := cluster3(t, "a", "b")
	cr.nodes["b"].stop()
	c, err := cr.client(nil, "a", "b")
	if err != nil {
		t.Fatalf("given two addresses of which one answers: %v", err)
	}
	if err := c.Ping(short(t)); err != nil {
		t.Fatal(err)
	}
}

// Strict, as an option and in the address: the client holds to the addresses it was given,
// whatever the list says. It learns the names of the nodes it was given, asks no other, and
// when the nodes it was given are gone the program is told so.
func TestAStrictClientAsksOnlyTheNodesItWasGiven(t *testing.T) {
	for what, strict := range map[string]func(cr *crowd) (*Client, error){
		"the option": func(cr *crowd) (*Client, error) { return cr.client([]Option{Strict()}, "a") },
		"the address": func(cr *crowd) (*Client, error) {
			c, err := Connect(short(cr.t), "syngodb://"+cr.nodes["a"].address()+"?strict=true", Login("ann", "a password"))
			if c != nil {
				cr.t.Cleanup(func() { _ = c.Close() })
			}
			return c, err
		},
	} {
		cr := cluster3(t, "a", "b", "c")
		c, err := strict(cr)
		if err != nil {
			t.Fatalf("%s: %v", what, err)
		}
		if got := named(c); len(got) != 1 || !got["a"] {
			t.Fatalf("%s: a strict client holds %v", what, got)
		}
		if err := c.Ping(short(t)); err != nil {
			t.Fatal(err)
		}
		cr.nodes["a"].stop()
		if err := c.Ping(short(t)); !errors.Is(err, ErrConnection) {
			t.Fatalf("%s: with the one node it was given gone, a strict client says: %v", what, err)
		}
		for _, name := range []string{"b", "c"} {
			if n := cr.nodes[name]; len(n.hellos) != 0 {
				t.Fatalf("%s: a strict client dialled node %s", what, name)
			}
		}
	}
}

// The list (doc/protocol.md: "A driver keeps the list of the largest revision it was given",
// and asks Nodes when an answer tells it of a later list): a node that is no longer named is
// dropped, one that is new is asked when the others are gone, an earlier list changes nothing,
// and a welcome that carried a revision without its nodes has the client ask for them.
func TestTheClientKeepsTheListOfTheLargestRevision(t *testing.T) {
	cr := cluster3(t, "a", "b", "c")
	c, err := cr.client(nil, "a")
	if err != nil {
		t.Fatal(err)
	}
	// The list changes: c left, d came. An answer says the later revision, and the client asks.
	d := start(t, "d")
	cr.nodes["d"] = d
	d.script(func(*wire.Hello) (wire.Welcome, *wire.Error) { return cr.welcome(d), nil }, nil)
	cr.order, cr.revision = []string{"a", "b", "d"}, 4
	lists := func(req *wire.Request, resp *wire.Response) {
		switch req.Op {
		case wire.OpNodes:
			*resp = wire.Response{Result: wire.ResultNodes, Nodes: cr.list()}
		case wire.OpPing:
			resp.NodesRevision = cr.revision
		}
	}
	for _, n := range cr.nodes {
		n.script(nil, lists)
	}
	if err := c.Ping(short(t)); err != nil {
		t.Fatal(err)
	}
	if got := named(c); len(got) != 3 || !got["a"] || got["c"] {
		t.Fatalf("after the list changed the client holds %v", got)
	}
	if _, ok := named(c)["d"]; !ok {
		t.Fatalf("the client does not hold the node that came: %v", named(c))
	}
	if count, _ := cr.nodes["a"].seen(wire.OpNodes); count != 1 {
		t.Fatalf("told of a later list the client asked for it %d times", count)
	}
	// The same revision again, and an earlier list: nothing is asked, nothing changes.
	if err := c.Ping(short(t)); err != nil {
		t.Fatal(err)
	}
	if count, _ := cr.nodes["a"].seen(wire.OpNodes); count != 1 {
		t.Fatalf("told of the list it holds the client asked for it again (%d times)", count)
	}
	c.listed(nil, &wire.NodeList{Revision: 2, Nodes: []wire.Node{{Name: "x", Address: "192.0.2.9"}}})
	if _, ok := named(c)["x"]; ok {
		t.Fatal("an earlier list replaced a later one")
	}
	// A list that no longer names the node the program gave: its address is never given up,
	// while a node the client only learned of is dropped.
	cr.order, cr.revision = []string{"b", "d"}, 5
	if err := c.Ping(short(t)); err != nil {
		t.Fatal(err)
	}
	if got := named(c); len(got) != 3 || !got["a"] {
		t.Fatalf("after a list that no longer names the given node, the client holds %v", got)
	}
	cr.order, cr.revision = []string{"a", "b", "d"}, 6
	if err := c.Ping(short(t)); err != nil {
		t.Fatal(err)
	}
	// With a and b gone, the node that came serves.
	cr.nodes["a"].stop()
	cr.nodes["b"].stop()
	if err := c.Ping(short(t)); err != nil {
		t.Fatalf("with only the node that came left: %v", err)
	}
	if len(d.hellos) == 0 {
		t.Fatal("the node that came was never asked")
	}

	// A welcome that carried the revision without the nodes: the client asks for them.
	wide := cluster3(t, "a", "b")
	a := wide.nodes["a"]
	a.script(func(*wire.Hello) (wire.Welcome, *wire.Error) {
		w := wide.welcome(a)
		w.Nodes.Nodes = nil
		return w, nil
	}, func(req *wire.Request, resp *wire.Response) {
		if req.Op == wire.OpNodes {
			*resp = wire.Response{Result: wire.ResultNodes, Nodes: wide.list()}
		}
	})
	cw, err := wide.client(nil, "a")
	if err != nil {
		t.Fatal(err)
	}
	if err := cw.Ping(short(t)); err != nil {
		t.Fatal(err)
	}
	if got := named(cw); len(got) != 2 {
		t.Fatalf("after a welcome without its nodes and one request, the client holds %v", got)
	}
}

// A node that drains is asked nothing new while another serves (doc/protocol.md, `Welcome` 17
// and `Response` 258), and a transaction that stands at it goes on to its end.
func TestTheClientLeavesANodeThatDrains(t *testing.T) {
	cr := cluster3(t, "a", "b")
	c, err := cr.client(nil, "a")
	if err != nil {
		t.Fatal(err)
	}
	db := c.Database("data")
	tx, err := db.Begin(short(t))
	if err != nil {
		t.Fatal(err)
	}
	cr.nodes["a"].script(nil, func(req *wire.Request, resp *wire.Response) { resp.Draining = true })
	if _, err := tx.Collection("things").Put(short(t), map[string]any{"_id": "a"}); err != nil {
		t.Fatal(err)
	}
	// Told that the node drains: what is new goes elsewhere, the transaction stays.
	if doc, err := db.Collection("things").Get(short(t), "x"); err != nil || !strings.Contains(string(doc.JSON()), `"by":"b"`) {
		t.Fatalf("a read after the node said it drains: %v, %v", doc, err)
	}
	if err := tx.Commit(short(t)); err != nil {
		t.Fatalf("the transaction that stood at the node that drains: %v", err)
	}
	if count, _ := cr.nodes["a"].seen(wire.OpCommit); count != 1 {
		t.Fatalf("the commit went to the draining node %d times", count)
	}
	// A welcome that says the node drains: the same.
	dr := cluster3(t, "a", "b")
	a := dr.nodes["a"]
	a.script(func(*wire.Hello) (wire.Welcome, *wire.Error) {
		w := dr.welcome(a)
		w.Draining = true
		return w, nil
	}, nil)
	cd, err := dr.client(nil, "a")
	if err != nil {
		t.Fatal(err)
	}
	if doc, err := cd.Database("data").Collection("things").Get(short(t), "x"); err != nil || !strings.Contains(string(doc.JSON()), `"by":"b"`) {
		t.Fatalf("a read after a welcome that said the node drains: %v, %v", doc, err)
	}
	// A node that drains without having said so to this client, and cuts its sessions: the
	// client learns it from the welcome of the session it makes next, ends that session, and
	// writes at the other. With no other that serves, it stays at the node that drains.
	er := cluster3(t, "a", "b")
	a = er.nodes["a"]
	ce, err := er.client(nil, "a")
	if err != nil {
		t.Fatal(err)
	}
	things := ce.Database("data").Collection("things")
	if _, err := things.Put(short(t), map[string]any{"_id": "a"}); err != nil {
		t.Fatal(err)
	}
	before, _ := a.seen(wire.OpPut)
	a.script(func(*wire.Hello) (wire.Welcome, *wire.Error) {
		w := er.welcome(a)
		w.Draining = true
		return w, nil
	}, nil)
	a.hangUp()
	// A session that waited no longer than this is trusted with a write, and one that ended
	// under a write tells nothing of the write: the client waits, as a program between two
	// requests does.
	time.Sleep(trusted + 100*time.Millisecond)
	if _, err := things.Put(short(t), map[string]any{"_id": "b"}); err != nil {
		t.Fatalf("a write after the node that drains cut its sessions: %v", err)
	}
	if after, _ := a.seen(wire.OpPut); after != before {
		t.Fatalf("the node that drains was sent %d writes after it said so in a welcome", after-before)
	}
	if count, _ := er.nodes["b"].seen(wire.OpPut); count != 1 {
		t.Fatalf("the other node was sent %d writes", count)
	}
	er.nodes["b"].stop()
	time.Sleep(trusted + 100*time.Millisecond)
	if _, err := things.Put(short(t), map[string]any{"_id": "c"}); err != nil {
		t.Fatalf("a write when only the node that drains is left: %v", err)
	}
	if after, _ := a.seen(wire.OpPut); after != before+1 {
		t.Fatalf("the node that drains, the only one left, was sent %d writes", after-before)
	}
}

// Stale and partial reads are views of a database handle (question 4 of Scale's d6_notes.md):
// what is read through one says what will do, and what is written through it, or read in a
// transaction that writes, says nothing.
func TestStaleAndPartialAreSaidOfReadsOnly(t *testing.T) {
	cr := cluster3(t, "a")
	c, err := cr.client(nil, "a")
	if err != nil {
		t.Fatal(err)
	}
	db := c.Database("data")
	for what, c := range map[string]struct {
		db   *DB
		want uint32
	}{
		"the handle as it is": {db, 0},
		"stale":               {db.Stale(), wire.WillDoStale},
		"partial":             {db.Partial(), wire.WillDoPartial},
		"both":                {db.Stale().Partial(), wire.WillDoStale | wire.WillDoPartial},
	} {
		things := c.db.Collection("things")
		a := cr.nodes["a"]
		check := func(op wire.Op, want uint32) {
			t.Helper()
			if count, last := a.seen(op); count == 0 || last.willDo != want {
				t.Fatalf("%s: a request of kind %d says %d will do, and should say %d", what, op, last.willDo, want)
			}
		}
		if _, err := things.Get(short(t), "x"); err != nil {
			t.Fatal(err)
		}
		check(wire.OpGet, c.want)
		if _, err := things.Exists(short(t), "x"); err != nil {
			t.Fatal(err)
		}
		check(wire.OpExists, c.want)
		if _, err := c.db.Collections(short(t)); err != nil {
			t.Fatal(err)
		}
		check(wire.OpCollections, c.want)
		if _, err := things.Put(short(t), map[string]any{"_id": "a"}); err != nil {
			t.Fatal(err)
		}
		check(wire.OpPut, 0)
		tx, err := c.db.Begin(short(t))
		if err != nil {
			t.Fatal(err)
		}
		check(wire.OpBegin, 0)
		tx.Rollback()
		view, err := c.db.BeginView(short(t))
		if err != nil {
			t.Fatal(err)
		}
		check(wire.OpBegin, c.want)
		view.Rollback()
		if c.db.Name() != "data" {
			t.Fatalf("%s: the view is of the database %q", what, c.db.Name())
		}
	}
}

// The function of an Update runs again where a node says it may (doc/protocol.md, `Error` 8,
// value 2): the transaction is over with nothing of it written, since the member that kept it
// holds the pen no more. Without the node's word it does not run again.
func TestAnUpdateRunsAgainWhenANodeSaysItsFunctionMay(t *testing.T) {
	for what, c := range map[string]struct {
		again uint32
		at    wire.Op
		runs  int
		is    error
	}{
		"on a write inside, with the node's word": {wire.AgainFunction, wire.OpPut, 2, nil},
		"on the commit, with the node's word":     {wire.AgainFunction, wire.OpCommit, 2, nil},
		"on a write inside, without it":           {0, wire.OpPut, 1, syngo.ErrTxExpired},
		"on the commit, without it":               {0, wire.OpCommit, 1, syngo.ErrTxExpired},
	} {
		cr := cluster3(t, "a")
		cl, err := cr.client(nil, "a")
		if err != nil {
			t.Fatal(err)
		}
		refused := false
		cr.nodes["a"].script(nil, func(req *wire.Request, resp *wire.Response) {
			if req.Op == c.at && !refused {
				refused = true
				*resp = wire.Response{Result: wire.ResultError, Error: wire.Error{Code: wire.CodeTxExpired, Message: "the pen moved", Again: c.again}}
			}
		})
		runs := 0
		err = cl.Database("data").Update(short(t), func(tx *Tx) error {
			runs++
			_, err := tx.Collection("things").Put(short(t), map[string]any{"_id": "a"})
			return err
		})
		if runs != c.runs || !errors.Is(err, c.is) || (c.is == nil && err != nil) {
			t.Errorf("%s: the function ran %d times, and Update returned %v", what, runs, err)
		}
	}
}

// An attempt that lost to another begins again on its connection. Where the node there takes no
// transaction any more, as one that stops, it begins anew as a first one does, at another node,
// and does not say that it runs again what another ran.
func TestAnUpdateThatLostBeginsAtAnotherNodeWhereItsOwnTakesNone(t *testing.T) {
	cr := cluster3(t, "a", "b")
	cl, err := cr.client(nil, "a")
	if err != nil {
		t.Fatal(err)
	}
	stops := false
	cr.nodes["a"].script(nil, func(req *wire.Request, resp *wire.Response) {
		switch {
		case req.Op == wire.OpCommit:
			stops = true
			*resp = wire.Response{Result: wire.ResultError, Error: wire.Error{Code: wire.CodeConflict, Message: "lost"}}
		case req.Op == wire.OpBegin && stops:
			*resp = wire.Response{Result: wire.ResultError, Error: wire.Error{Code: wire.CodeNotFresh, Message: "this node stops"}}
		}
	})
	runs, again := 0, false
	cr.nodes["b"].script(nil, func(req *wire.Request, _ *wire.Response) {
		again = again || req.Op == wire.OpBegin && req.Again
	})
	if err := cl.Database("data").Update(short(t), func(tx *Tx) error {
		runs++
		_, err := tx.Collection("things").Put(short(t), map[string]any{"_id": "a"})
		return err
	}); err != nil || runs != 2 || again {
		t.Fatalf("the function ran %d times, told again at the other node %v, and Update returned %v", runs, again, err)
	}
	if n, _ := cr.nodes["b"].seen(wire.OpCommit); n != 1 {
		t.Fatalf("the other node committed %d times", n)
	}
}

// A node that says an entry the hello showed was lost has the client let it go and log in
// again without it (doc/protocol.md, `POSITION_LOST`): the program sees nothing of it.
func TestAHelloWhoseEntryWasLostIsSentAgainWithoutIt(t *testing.T) {
	cr := cluster3(t, "a", "b")
	c, err := cr.client(nil, "a")
	if err != nil {
		t.Fatal(err)
	}
	b := cr.nodes["b"]
	b.script(func(hello *wire.Hello) (wire.Welcome, *wire.Error) {
		if hello.Position != "" {
			return wire.Welcome{}, &wire.Error{Code: wire.CodePositionLost, Message: "lost", Detail: wire.DetailLost,
				Lost: wire.LostPosition{Position: []byte(hello.Position)}}
		}
		w := cr.welcome(b)
		w.Position = written(0, []entry{of("own", 5, 1, noTime)}, nil)
		return w, nil
	}, nil)
	cr.nodes["a"].stop()
	if err := c.Ping(short(t)); err != nil {
		t.Fatalf("with a node that says the hello's entry was lost: %v", err)
	}
	if len(b.hellos) != 2 || b.hello(0).Position == "" || b.hello(1).Position != "" {
		t.Fatalf("the node read %d hellos; the second carries %x", len(b.hellos), b.hello(-1).Position)
	}
	if _, last := b.seen(wire.OpPing); !bytes.Equal(last.position, written(0, []entry{of("own", 5, 1, noTime)}, nil)) {
		t.Fatalf("after the welcome gave another entry, a request carries %x", last.position)
	}
}

// A place is asked before another when it is usable, then when it is of the client's own site,
// then by the shorter round trip, a place never measured last; and the round trip is smoothed
// as TCP smooths its own.
func TestWhichNodeIsAskedFirst(t *testing.T) {
	near, far, fresh := &place{near: true, trip: 9 * time.Millisecond}, &place{trip: time.Millisecond}, &place{}
	aside, leaving := &place{near: true, trip: time.Microsecond, aside: true}, &place{trip: time.Microsecond, leaving: true}
	for _, c := range []struct {
		first, second *place
		what          string
	}{
		{near, far, "one of the client's own site before a nearer one of another"},
		{far, fresh, "one that was measured before one that never was"},
		{far, aside, "one that serves before one set aside, however near"},
		{fresh, leaving, "one never measured before one that drains"},
		{far, &place{trip: 2 * time.Millisecond}, "the shorter round trip"},
	} {
		if !better(c.first, c.second) || better(c.second, c.first) {
			t.Errorf("not asked first: %s", c.what)
		}
	}
	p := &place{}
	p.measured(80 * time.Millisecond)
	if p.trip != 80*time.Millisecond {
		t.Fatalf("the first measure is kept as %v", p.trip)
	}
	p.measured(160 * time.Millisecond)
	if p.trip != 90*time.Millisecond {
		t.Fatalf("after 80 ms and 160 ms the round trip is held as %v, and should be 90 ms", p.trip)
	}
	p.measured(0)
	if p.trip != 90*time.Millisecond {
		t.Fatalf("a measure of nothing changed the round trip to %v", p.trip)
	}
}

// The client's own look at its nodes (question 4 of Scale's r4_notes.md): while the program
// sends nothing, it asks one node for the list at half the idle time the welcome states, so a
// silent client still learns of a change; it tries again what it had set aside; and while the
// program does send, the answers tell it and it asks nothing by itself.
func TestASilentClientAsksForTheListByItself(t *testing.T) {
	cr := cluster3(t, "a", "b")
	cr.idle = 1
	c, err := cr.client(nil, "a")
	if err != nil {
		t.Fatal(err)
	}
	lists := func(req *wire.Request, resp *wire.Response) {
		if req.Op == wire.OpNodes {
			*resp = wire.Response{Result: wire.ResultNodes, Nodes: cr.list()}
		}
	}
	for _, n := range cr.nodes {
		n.script(nil, lists)
	}
	asked := func() (count int) {
		for _, n := range cr.nodes {
			one, _ := n.seen(wire.OpNodes)
			count += one
		}
		return count
	}
	// While the program sends, nothing is asked by the client itself.
	for end := time.Now().Add(1200 * time.Millisecond); time.Now().Before(end); time.Sleep(50 * time.Millisecond) {
		if err := c.Ping(short(t)); err != nil {
			t.Fatal(err)
		}
	}
	if n := asked(); n != 0 {
		t.Fatalf("while the program sent requests the client asked for the list %d times by itself", n)
	}
	// Silent: asked within a little more than half the idle time, twice over.
	c.setAside(c.given()[0])
	// A node came meanwhile: the silent client learns of it.
	d := start(t, "d")
	cr.nodes["d"] = d
	d.script(func(*wire.Hello) (wire.Welcome, *wire.Error) { return cr.welcome(d), nil }, lists)
	cr.order, cr.revision = []string{"a", "b", "d"}, 4
	deadline := time.Now().Add(3 * time.Second)
	for asked() == 0 && time.Now().Before(deadline) {
		time.Sleep(20 * time.Millisecond)
	}
	if asked() == 0 {
		t.Fatal("a silent client did not ask for the list within three times half the idle time")
	}
	for _, ok := named(c)["d"]; !ok && time.Now().Before(deadline); _, ok = named(c)["d"] {
		time.Sleep(20 * time.Millisecond)
	}
	if _, ok := named(c)["d"]; !ok {
		t.Fatalf("a silent client did not learn of the node that came: %v", named(c))
	}
	c.mu.Lock()
	aside := c.places[0].aside
	c.mu.Unlock()
	if aside {
		t.Fatal("what was set aside is not tried again at the client's next look")
	}
	// Closed: the loop ends, and asks no more.
	_ = c.Close()
	c.mu.Lock()
	stop := c.cl.stop
	c.mu.Unlock()
	select {
	case <-stop:
	default:
		t.Fatal("a closed client's loop was not told to end")
	}
	time.Sleep(100 * time.Millisecond)
	before := asked()
	time.Sleep(1200 * time.Millisecond)
	if asked() != before {
		t.Fatal("a closed client still asks for the list")
	}
}

// Site addresses (node.md of Scale, 10.4: "The driver uses the site addresses of every node of
// the site it was started at"): where the address the client dialled is one of a site's, it
// dials every node at its address of that site and asks those first; a node with no address of
// that site is dialled at the address it states for everyone.
func TestAClientUsesTheAddressesOfItsOwnSite(t *testing.T) {
	cr := cluster3(t, "a", "b", "c")
	host := func(name string) string { h, _, _ := net.SplitHostPort(cr.nodes[name].address()); return h }
	sited := func() wire.NodeList {
		return wire.NodeList{Revision: cr.revision, Nodes: []wire.Node{
			{Name: "a", Address: "a.elsewhere.example", Sites: []wire.Site{{Name: "hall", Addresses: []string{host("a")}}, {Name: "yard", Addresses: []string{"192.0.2.1"}}}},
			{Name: "b", Address: "b.elsewhere.example", Sites: []wire.Site{{Name: "yard", Addresses: []string{"192.0.2.2"}}, {Name: "hall", Addresses: []string{cr.nodes["b"].address()}}}},
			{Name: "c", Address: cr.nodes["c"].address(), Sites: []wire.Site{{Name: "yard", Addresses: []string{"192.0.2.3"}}}},
		}}
	}
	for _, n := range cr.nodes {
		n.script(func(*wire.Hello) (wire.Welcome, *wire.Error) {
			w := cr.welcome(n)
			w.Nodes = sited()
			return w, nil
		}, nil)
	}
	c, err := cr.client(nil, "a")
	if err != nil {
		t.Fatal(err)
	}
	c.mu.Lock()
	site := c.cl.site
	at := map[string]*place{}
	for _, p := range c.places {
		at[p.name] = p
	}
	b, cc := *at["b"], *at["c"]
	c.mu.Unlock()
	if site != "hall" {
		t.Fatalf("the client takes itself to be in the site %q", site)
	}
	if b.addr.address != cr.nodes["b"].address() || !b.near {
		t.Fatalf("a node of the client's site is dialled at %s (near: %v)", b.addr.address, b.near)
	}
	if cc.addr.address != cr.nodes["c"].address() || cc.near {
		t.Fatalf("a node with no address of the client's site is dialled at %s (near: %v)", cc.addr.address, cc.near)
	}
	// With the node it was given gone, the node of its own site is asked before the other.
	cr.nodes["a"].stop()
	if doc, err := c.Database("data").Collection("things").Get(short(t), "x"); err != nil || !strings.Contains(string(doc.JSON()), `"by":"b"`) {
		t.Fatalf("with the given node gone the client asked: %v, %v", doc, err)
	}
}

// Several nodes are named in one address, separated by commas, each with its port or the
// default; and what may follow the question mark.
func TestAnAddressNamesSeveralNodes(t *testing.T) {
	where, err := parse("syngodbs://a.example,b.example:31416,[fd00::3]:31417/orders?strict=true&insecure=true")
	if err != nil {
		t.Fatal(err)
	}
	all := append([]address{where}, where.others...)
	want := []string{"a.example:31415", "b.example:31416", "[fd00::3]:31417"}
	if len(all) != 3 {
		t.Fatalf("three nodes were named, and %d were read", len(all))
	}
	for i, one := range all {
		if one.address != want[i] || one.database != "orders" || !one.secure || !one.insecure || !one.strict {
			t.Errorf("node %d was read as %+v", i, one)
		}
	}
	if one, err := parse("syngodb://a.example"); err != nil || one.others != nil || one.strict {
		t.Errorf("one node: %+v, %v", one, err)
	}
	for _, text := range []string{
		"syngodbs://a.example,,c.example",
		"syngodbs://a.example,",
		"syngodbs://,a.example",
		"syngodbs://a.example,b.example:port",
		"syngodbs://a.example?strict=yes",
		"syngodbs://ann:secret@a.example,b.example",
	} {
		if got, err := parse(text); err == nil {
			t.Errorf("%s was read as %+v", text, got)
		} else if strings.Contains(err.Error(), "secret") {
			t.Errorf("the error of %s repeats what may be a password: %v", text, err)
		}
	}
}

// The function of an Update whose session is lost before its commit was sent runs again at
// another node of a cluster; against a Server it does not, as before; and a commit that was
// sent and not answered is never sent again: its outcome is not known.
func TestAnUpdateWhoseSessionIsLostRunsAgainInACluster(t *testing.T) {
	cr := cluster3(t, "a", "b")
	c, err := cr.client(nil, "a")
	if err != nil {
		t.Fatal(err)
	}
	a := cr.nodes["a"]
	runs := 0
	err = c.Database("data").Update(short(t), func(tx *Tx) error {
		if runs++; runs == 1 {
			a.stop()
		}
		_, err := tx.Collection("things").Put(short(t), map[string]any{"_id": "a"})
		return err
	})
	if err != nil || runs != 2 {
		t.Fatalf("the function ran %d times, and Update returned %v", runs, err)
	}
	if count, _ := cr.nodes["b"].seen(wire.OpCommit); count != 1 {
		t.Fatalf("the transaction was committed %d times at the other node", count)
	}
	// A commit that was sent and never answered: the outcome is not known, and nothing runs again.
	b := cr.nodes["b"]
	b.script(nil, func(req *wire.Request, resp *wire.Response) {
		if req.Op == wire.OpCommit {
			go b.stop()
			time.Sleep(200 * time.Millisecond)
		}
	})
	runs = 0
	err = c.Database("data").Update(short(t), func(tx *Tx) error {
		runs++
		_, err := tx.Collection("things").Put(short(t), map[string]any{"_id": "b"})
		return err
	})
	if !errors.Is(err, syngo.ErrOutcomeUnknown) || runs != 1 {
		t.Fatalf("a commit that was sent and not answered: the function ran %d times, and Update returned %v", runs, err)
	}
}

// When a connection to a node ends under a request, the node is taken to be gone: what waits
// at it is let go and it is set aside, so that a program is told once at the most that the
// outcome of a write is not known, however many connections waited at the node. Against a
// Server nothing changes: there is nowhere else to go.
func TestWhatWaitsAtANodeThatDiedIsLetGo(t *testing.T) {
	cr := cluster3(t, "a", "b")
	c, err := cr.client(nil, "a")
	if err != nil {
		t.Fatal(err)
	}
	things := c.Database("data").Collection("things")
	// Three connections wait at the node the program named.
	var held []*Tx
	for range 3 {
		tx, err := c.Database("data").Begin(short(t))
		if err != nil {
			t.Fatal(err)
		}
		held = append(held, tx)
	}
	for _, tx := range held {
		tx.Rollback()
	}
	c.mu.Lock()
	waiting := len(c.places[0].idle)
	c.mu.Unlock()
	if waiting < 3 {
		t.Fatalf("the premise of this test does not hold: %d connections wait at the node", waiting)
	}
	cr.nodes["a"].stop()
	unknown := 0
	for i := range 6 {
		if _, err := things.Put(short(t), map[string]any{"_id": "a"}); errors.Is(err, syngo.ErrOutcomeUnknown) {
			unknown++
		} else if err != nil {
			t.Fatalf("write %d after the node died: %v", i, err)
		}
	}
	if unknown > 1 {
		t.Fatalf("with three connections waiting at a node that died, %d writes were of an outcome nobody knows", unknown)
	}
	c.mu.Lock()
	left, aside := len(c.places[0].idle), c.places[0].aside
	c.mu.Unlock()
	if left != 0 || !aside {
		t.Fatalf("at the node that died %d connections still wait, and it is set aside: %v", left, aside)
	}
}

// A request that asked for nothing to be changed, sent on a connection that waited in the pool
// and turned out dead, is sent once more on a NEW connection, never on another that waited:
// what waits may be as dead. So a program whose sessions the server closed (its user was
// given another password) is told what the server says to its new login, and not that a
// connection was lost. Against a Server and against a cluster alike.
func TestARequestIsSentOnceMoreOnANewConnectionOnly(t *testing.T) {
	for what, clustered := range map[string]bool{"a Server": false, "a cluster": true} {
		n := start(t, "a")
		plain := func(*wire.Hello) (wire.Welcome, *wire.Error) {
			w := wire.Welcome{Protocol: 1, ServerVersion: "test", Role: wire.RoleAdmin, MaxFrame: wire.MaxFrame, MaxMessage: 16 << 20, MaxCursors: 8}
			if clustered {
				w.Cluster, w.Generation, w.GenerationNumber, w.NodeName, w.Versions = testCluster, testGeneration, 1, "a", []byte{1}
				w.Nodes = wire.NodeList{Revision: 1, Nodes: []wire.Node{{Name: "a", Address: n.address()}}}
			}
			return w, nil
		}
		n.script(plain, nil)
		c, err := Connect(short(t), "syngodb://"+n.address(), Login("ann", "a password"))
		if err != nil {
			t.Fatal(err)
		}
		defer c.Close()
		// Four connections wait in the pool.
		var held []*Tx
		for range 4 {
			tx, err := c.Database("data").BeginView(short(t))
			if err != nil {
				t.Fatal(err)
			}
			held = append(held, tx)
		}
		for _, tx := range held {
			tx.Rollback()
		}
		// The server closes every session, and refuses the login from here on.
		n.script(func(*wire.Hello) (wire.Welcome, *wire.Error) {
			return wire.Welcome{}, &wire.Error{Code: wire.CodeUnauthenticated, Message: "the password is another"}
		}, nil)
		n.hangUp()
		time.Sleep(50 * time.Millisecond)
		for i := range 4 {
			if _, err := c.Database("data").Collection("things").Exists(short(t), "x"); !errors.Is(err, ErrUnauthenticated) {
				t.Fatalf("%s: read %d after the server closed its sessions is told: %v", what, i, err)
			}
		}
	}
}
