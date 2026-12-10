package syngodrv

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/syngodb/syngo"
	"github.com/syngodb/syngodrv/wire"
)

// A cluster that is hurt, as a program meets it (doc/protocol.md, "A cluster"; doc/manual/
// clusters.md): the tests here are of nodes that fail the ways machines do.

// aside says which of a client's places are set aside, by the names of their nodes, and which
// is asked first.
func asideOf(c *Client) (aside map[string]bool, preferred string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	aside = map[string]bool{}
	for _, p := range c.places {
		aside[p.name] = p.aside
	}
	if c.cl.preferred != nil {
		preferred = c.cl.preferred.name
	}
	return aside, preferred
}

// A node that answers nothing and ends nothing (a machine without power, a cut cable, a
// firewall that drops) is set aside like one that refuses. At Connect, where the first of two
// addresses is the silent one, the second serves within the program's time, and the silent
// one is asked once. Under a request, a node that answered neither the request nor the word
// to stop it is doubted: what waits at it is let go, the next request makes a new session
// there in half of its time, finds nobody, and is served elsewhere; from then the node is set
// aside. The cluster of this test states no idle time: the client has no look of its own,
// and what is proven is the requests' doing. (The scripted node takes connections and says
// nothing: a machine that is gone does not even take them, and is found out the same way, by
// the part of the time it is given.)
func TestANodeThatAnswersNothingIsSetAside(t *testing.T) {
	cr := cluster3(t, "a", "b", "c")
	a := cr.nodes["a"]
	a.mute(true)
	began := time.Now()
	ctx, cancel := context.WithTimeout(context.Background(), 4*time.Second)
	defer cancel()
	c, err := Connect(ctx, "syngodb://"+a.address()+","+cr.nodes["b"].address(), Login("ann", "a password"))
	if err != nil {
		t.Fatalf("given a silent node and one that serves, after %v: %v", time.Since(began), err)
	}
	t.Cleanup(func() { _ = c.Close() })
	a.mu.Lock()
	dialled := len(a.conns)
	a.mu.Unlock()
	if dialled != 1 {
		t.Fatalf("at Connect the silent node was asked %d times", dialled)
	}
	if err := c.Ping(short(t)); err != nil {
		t.Fatal(err)
	}
	// It serves again, is the node asked first, and goes silent while a session waits there.
	a.mute(false)
	things := c.Database("data").Collection("things")
	prefer := func() {
		c.mu.Lock()
		defer c.mu.Unlock()
		for _, p := range c.places {
			if p.aside = false; p.addr.address == a.address() {
				c.cl.preferred = p
			}
		}
	}
	prefer()
	if doc, err := things.Get(short(t), "x"); err != nil || !strings.Contains(string(doc.JSON()), `"by":"a"`) {
		t.Fatalf("the node asked first: %v, %v", doc, err)
	}
	// Two sessions wait there.
	one, err := c.take(short(t))
	if err != nil {
		t.Fatal(err)
	}
	two, err := c.take(short(t))
	if err != nil {
		t.Fatal(err)
	}
	c.give(one)
	c.give(two)
	a.mute(true)
	brief, stop := context.WithTimeout(context.Background(), 300*time.Millisecond)
	_, err = things.Get(brief, "x")
	stop()
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("a request a silent node never answered: %v", err)
	}
	c.mu.Lock()
	waiting := 0
	for _, p := range c.places {
		if p.addr.address == a.address() {
			waiting = len(p.idle)
		}
	}
	c.mu.Unlock()
	if waiting != 0 {
		t.Fatalf("%d sessions still wait at a node that answered neither a request nor the word to stop it", waiting)
	}
	// The next request gives the node half of its time, and is served elsewhere.
	began = time.Now()
	within, done := context.WithTimeout(context.Background(), 3*time.Second)
	doc, err := things.Get(within, "x")
	done()
	if err != nil || strings.Contains(string(doc.JSON()), `"by":"a"`) || time.Since(began) > 2500*time.Millisecond {
		t.Fatalf("the request after a node went silent, after %v: %v, %v", time.Since(began), doc, err)
	}
	if aside, _ := asideOf(c); !aside["a"] {
		t.Fatal("a node that did not welcome a new session in its part of the time was not set aside")
	}
	// The one after it is served at once.
	began = time.Now()
	if _, err := things.Get(short(t), "x"); err != nil || time.Since(began) > time.Second {
		t.Fatalf("a request while a node is set aside, after %v: %v", time.Since(began), err)
	}
}

// A node that does not answer one request, nor the word to stop it, may be a node that waits
// for another (a member that carried a write to a pen that is gone): it is doubted, not set
// aside. What waited at it is let go, and it serves the next request on a new session.
func TestANodeThatLeftOneRequestUnansweredIsNotSetAside(t *testing.T) {
	cr := cluster3(t, "a", "b")
	c, err := cr.client(nil, "a")
	if err != nil {
		t.Fatal(err)
	}
	a := cr.nodes["a"]
	hold := make(chan struct{})
	t.Cleanup(func() { close(hold) })
	a.script(nil, func(req *wire.Request, resp *wire.Response) {
		if req.Op == wire.OpPut {
			<-hold
		}
	})
	things := c.Database("data").Collection("things")
	brief, stop := context.WithTimeout(context.Background(), 200*time.Millisecond)
	_, err = things.Put(brief, map[string]any{"_id": "a"})
	stop()
	if !errors.Is(err, syngo.ErrOutcomeUnknown) {
		t.Fatalf("a write the node never answered: %v", err)
	}
	if aside, preferred := asideOf(c); aside["a"] || preferred != "a" {
		t.Fatalf("a node that left one request unanswered: set aside %v, asked first %q", aside["a"], preferred)
	}
	doc, err := things.Get(short(t), "x")
	if err != nil || !strings.Contains(string(doc.JSON()), `"by":"a"`) {
		t.Fatalf("the request after it: %v, %v", doc, err)
	}
	a.mu.Lock()
	sessions := len(a.hellos)
	a.mu.Unlock()
	if sessions != 2 {
		t.Fatalf("the node that left a request unanswered was logged in at %d times: the request after it wants a new session", sessions)
	}
}

// A node that has no turn for a login within its part of a request's time is there: another
// is asked, and the node is not set aside. And a node is given all of a request's time where
// the only others left are ones the client already set aside.
func TestANodeThatIsBusyIsNotSetAside(t *testing.T) {
	cr := cluster3(t, "a", "b", "c")
	c, err := cr.client(nil, "a")
	if err != nil {
		t.Fatal(err)
	}
	a := cr.nodes["a"]
	a.script(func(*wire.Hello) (wire.Welcome, *wire.Error) {
		return wire.Welcome{}, &wire.Error{Code: wire.CodeBusy, Message: "no turn for a login now", WaitMS: 20}
	}, nil)
	c.mu.Lock()
	var at, others []*place
	for _, p := range c.places {
		p.idle = closeAll(p.idle)
		if p.name == "a" {
			c.cl.preferred, at = p, append(at, p)
		} else {
			others = append(others, p)
		}
	}
	c.mu.Unlock()
	began := time.Now()
	within, done := context.WithTimeout(context.Background(), 2*time.Second)
	doc, err := c.Database("data").Collection("things").Get(within, "x")
	done()
	if err != nil || strings.Contains(string(doc.JSON()), `"by":"a"`) || time.Since(began) > 1800*time.Millisecond {
		t.Fatalf("a request while the node asked first has no turn for a login, after %v: %v, %v", time.Since(began), doc, err)
	}
	if aside, _ := asideOf(c); aside["a"] {
		t.Fatal("a node that had no turn for a login was set aside")
	}
	// Which place is given a part of the time, and which all of it.
	if !c.another(nil, at[0]) {
		t.Fatal("beside a node that serves, with two more that serve, none is said to be left")
	}
	c.mu.Lock()
	for _, p := range others {
		p.aside = true
	}
	c.mu.Unlock()
	if c.another(nil, at[0]) {
		t.Fatal("a node that serves is given a part of the time for the sake of nodes that were set aside")
	}
	if !c.another(nil, others[0]) {
		t.Fatal("a node that was set aside is given all of the time while one that serves is left")
	}
	if c.another(map[*place]bool{at[0]: true, others[1]: true}, others[0]) {
		t.Fatal("the last place left is given a part of the time")
	}
}

// A node whose session ends under a request that was just made on it (the node died a moment
// after it welcomed the session) is not the only one in a cluster: a request that changes
// nothing is asked again, of another.
func TestAReadOnASessionJustMadeIsAskedElsewhereWhenItsNodeDies(t *testing.T) {
	cr := cluster3(t, "a", "b")
	c, err := cr.client(nil, "a")
	if err != nil {
		t.Fatal(err)
	}
	a := cr.nodes["a"]
	a.script(nil, func(req *wire.Request, resp *wire.Response) {
		if req.Op == wire.OpGet {
			go a.stop()
			time.Sleep(200 * time.Millisecond)
		}
	})
	c.mu.Lock()
	for _, p := range c.places {
		p.idle = closeAll(p.idle)
	}
	c.mu.Unlock()
	doc, err := c.Database("data").Collection("things").Get(short(t), "x")
	if err != nil || !strings.Contains(string(doc.JSON()), `"by":"b"`) {
		t.Fatalf("a read on a session just made, whose node died under it: %v, %v", doc, err)
	}
}

// The client's own look does not ask a silent node again, whatever it measured of it while it
// lived: a place that was set aside is tried at every look, and is asked again only once it
// answered.
func TestTheClientsLookLeavesASilentNodeAside(t *testing.T) {
	cr := cluster3(t, "a", "b", "c")
	cr.idle = 1
	c, err := cr.client(nil, "a")
	if err != nil {
		t.Fatal(err)
	}
	a := cr.nodes["a"]
	things := c.Database("data").Collection("things")
	if _, err := things.Get(short(t), "x"); err != nil {
		t.Fatal(err)
	}
	// The nearest by far while it lived, and not the node asked first; then silent. No
	// request meets it: the look tries it in its turn, and sets it aside by itself.
	a.mute(true)
	c.mu.Lock()
	for _, p := range c.places {
		if p.idle = closeAll(p.idle); p.name == "a" {
			p.trip = time.Microsecond
		} else if p.name == "b" {
			c.cl.preferred = p
		}
	}
	c.mu.Unlock()
	for end := time.Now().Add(4 * time.Second); ; time.Sleep(50 * time.Millisecond) {
		aside, preferred := asideOf(c)
		if preferred == "a" {
			t.Fatal("the client's look made a silent node the one asked first, by what it measured of it while it lived")
		}
		if aside["a"] {
			break
		}
		if time.Now().After(end) {
			t.Fatal("the client's look did not set a silent node aside")
		}
	}
	// Three looks later it is still aside, and not the node asked first.
	time.Sleep(1700 * time.Millisecond)
	if aside, preferred := asideOf(c); !aside["a"] || preferred == "a" {
		t.Fatalf("a silent node after three looks: set aside %v, asked first %q", aside["a"], preferred)
	}
	if doc, err := things.Get(short(t), "x"); err != nil || strings.Contains(string(doc.JSON()), `"by":"a"`) {
		t.Fatalf("a request while a node is silent: %v, %v", doc, err)
	}
	// It answers again: a look finds it, and it is asked again.
	a.mute(false)
	for end := time.Now().Add(5 * time.Second); ; time.Sleep(50 * time.Millisecond) {
		if aside, _ := asideOf(c); !aside["a"] {
			break
		}
		if time.Now().After(end) {
			t.Fatal("a node that answers again is still set aside")
		}
	}
}

// A node that refuses a hello because it is behind, cut off or stopping (doc/protocol.md,
// `NOT_FRESH` and `NO_MAJORITY`: "goes to another node") is left for another: the program sees
// no error while one node serves, at Connect and under a request, and sees the node's own
// error when none does.
func TestAHelloANodeRefusesBecauseItIsBehindGoesElsewhere(t *testing.T) {
	for _, code := range []uint32{wire.CodeNotFresh, wire.CodeNoMajority} {
		is := ErrNotFresh
		if code == wire.CodeNoMajority {
			is = ErrNoMajority
		}
		refuses := func(*wire.Hello) (wire.Welcome, *wire.Error) {
			return wire.Welcome{}, &wire.Error{Code: code, Message: "this node is behind", Again: wire.AgainRequest}
		}
		// At Connect: the second of two addresses refuses, the first serves.
		cr := cluster3(t, "a", "b", "c")
		cr.nodes["b"].script(refuses, nil)
		c, err := cr.client(nil, "a", "b")
		if err != nil {
			t.Fatalf("code %d: given a node that serves and one that is behind: %v", code, err)
		}
		// Under a request: the node asked first refuses every new session, and none waits
		// there.
		a := cr.nodes["a"]
		a.script(refuses, nil)
		cr.nodes["b"].script(func(*wire.Hello) (wire.Welcome, *wire.Error) { return cr.welcome(cr.nodes["b"]), nil }, nil)
		fresh := func() {
			c.mu.Lock()
			defer c.mu.Unlock()
			for _, p := range c.places {
				p.aside, p.idle = false, closeAll(p.idle)
				if p.name == "a" {
					c.cl.preferred = p
				}
			}
		}
		fresh()
		a.mu.Lock()
		hellos := len(a.hellos)
		a.mu.Unlock()
		things := c.Database("data").Collection("things")
		for i := range 3 {
			doc, err := things.Get(short(t), "x")
			if err != nil || strings.Contains(string(doc.JSON()), `"by":"a"`) {
				t.Fatalf("code %d: read %d while the node asked first refuses its hello: %v, %v", code, i, doc, err)
			}
		}
		a.mu.Lock()
		refused := len(a.hellos) - hellos
		a.mu.Unlock()
		if aside, preferred := asideOf(c); refused != 1 || !aside["a"] || preferred == "a" {
			t.Fatalf("code %d: a node that refused the hello was asked %d times, is set aside %v, and asked first is %q", code, refused, aside["a"], preferred)
		}
		// Every node refuses: the program is shown what the nodes say.
		for _, n := range cr.nodes {
			n.script(refuses, nil)
		}
		fresh()
		if _, err := things.Get(short(t), "x"); !errors.Is(err, is) {
			t.Fatalf("code %d: a read while every node refuses its hello: %v", code, err)
		}
	}
	// Beside its refusal a node says that it takes no new session: it is one that leaves.
	cr := cluster3(t, "a", "b")
	c, err := cr.client(nil, "a")
	if err != nil {
		t.Fatal(err)
	}
	a := cr.nodes["a"]
	a.script(func(*wire.Hello) (wire.Welcome, *wire.Error) {
		return wire.Welcome{}, &wire.Error{Code: wire.CodeNotFresh, Message: "this node is stopping", Again: wire.AgainRequest}
	}, nil)
	a.leaving.Store(true)
	// No session waits at the node asked first: the next request makes one there.
	c.mu.Lock()
	for _, p := range c.places {
		p.idle = closeAll(p.idle)
	}
	c.mu.Unlock()
	if _, err := c.Database("data").Collection("things").Get(short(t), "x"); err != nil {
		t.Fatal(err)
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	for _, p := range c.places {
		if p.name == "a" && !p.leaving {
			t.Fatal("a node that said beside its refusal that it takes no new session is not taken for one that leaves")
		}
	}
}

// A commit that a node refuses with nothing done (it judges what the client was told before
// it serves any request: `NOT_FRESH`, `NO_MAJORITY`, `POSITION_UNKNOWN`, `POSITION_LOST`)
// leaves the session in its transaction: the driver settles it with a rollback before the
// connection waits for another request, which would otherwise be written into a transaction
// nobody commits. Where the node is only behind or cut off, an Update runs its function again
// at another node.
func TestACommitRefusedWithNothingDoneIsSettled(t *testing.T) {
	for code, is := range map[uint32]error{wire.CodeNotFresh: ErrNotFresh, wire.CodeNoMajority: ErrNoMajority,
		wire.CodePositionUnknown: ErrPositionUnknown, wire.CodePositionLost: ErrPositionLost} {
		cr := cluster3(t, "a", "b")
		c, err := cr.client(nil, "a")
		if err != nil {
			t.Fatal(err)
		}
		a := cr.nodes["a"]
		// The scripted node keeps what a session of a node does: in a transaction from Begin
		// to a commit that was done or a rollback.
		var mu sync.Mutex
		inside, alone := false, 0
		a.script(nil, func(req *wire.Request, resp *wire.Response) {
			mu.Lock()
			defer mu.Unlock()
			switch req.Op {
			case wire.OpBegin:
				inside = true
			case wire.OpRollback:
				inside = false
			case wire.OpCommit:
				*resp = wire.Response{Result: wire.ResultError, Error: wire.Error{Code: code, Message: "nothing was done", Again: wire.AgainRequest}}
			case wire.OpPut:
				if !inside {
					alone++
				}
			}
		})
		tx, err := c.Database("data").Begin(short(t))
		if err != nil {
			t.Fatal(err)
		}
		if _, err := tx.Collection("things").Put(short(t), map[string]any{"_id": "a"}); err != nil {
			t.Fatal(err)
		}
		if err := tx.Commit(short(t)); !errors.Is(err, is) {
			t.Fatalf("code %d: a commit the node refused: %v", code, err)
		}
		mu.Lock()
		still := inside
		mu.Unlock()
		if still {
			t.Fatalf("code %d: the session of a commit that was refused with nothing done was left in its transaction", code)
		}
		// An Update: where the node is behind or cut off its function runs again, elsewhere.
		// The node that refuses is the one asked first.
		c.mu.Lock()
		for _, p := range c.places {
			if p.aside = false; p.name == "a" {
				c.cl.preferred = p
			}
		}
		c.mu.Unlock()
		runs := 0
		err = c.Database("data").Update(short(t), func(tx *Tx) error {
			runs++
			_, err := tx.Collection("things").Put(short(t), map[string]any{"_id": "b"})
			return err
		})
		elsewhere := code == wire.CodeNotFresh || code == wire.CodeNoMajority
		switch committed, _ := cr.nodes["b"].seen(wire.OpCommit); {
		case elsewhere && (err != nil || runs != 2 || committed != 1):
			t.Fatalf("code %d: an Update whose commit a node refused: ran %d times, committed elsewhere %d times, %v", code, runs, committed, err)
		case !elsewhere && (!errors.Is(err, is) || runs != 1 || committed != 0):
			t.Fatalf("code %d: an Update whose commit a node refused for what the client holds: ran %d times, %v", code, runs, err)
		}
		mu.Lock()
		if inside {
			t.Fatalf("code %d: after the Update a session is left in its transaction", code)
		}
		mu.Unlock()
	}
}

// When a node says a transaction is over (doc/protocol.md, `Error` 8, value 2), its session is
// in no transaction from there, and the driver's Tx is over with it: what the function sends
// after that is not sent, where the node would write it alone, outside any transaction. An
// Update runs its function again, whatever the function made of the error.
func TestATransactionANodeEndedIsOverInTheDriverToo(t *testing.T) {
	cr := cluster3(t, "a")
	c, err := cr.client(nil, "a")
	if err != nil {
		t.Fatal(err)
	}
	var mu sync.Mutex
	inside, alone, expire := false, 0, true
	cr.nodes["a"].script(nil, func(req *wire.Request, resp *wire.Response) {
		mu.Lock()
		defer mu.Unlock()
		switch req.Op {
		case wire.OpBegin:
			inside = true
		case wire.OpRollback, wire.OpCommit:
			inside = false
		case wire.OpGet, wire.OpQuery:
			if inside && expire {
				inside, expire = false, false
				*resp = wire.Response{Result: wire.ResultError, Error: wire.Error{Code: wire.CodeTxExpired, Message: "the pen moved", Again: wire.AgainFunction}}
			} else if req.Op == wire.OpQuery {
				*resp = wire.Response{Result: wire.ResultBatch, Batch: wire.Batch{Documents: []wire.Document{{ID: "x", JSON: []byte(`{"_id":"x"}`)}}}}
			}
		case wire.OpPut:
			if !inside {
				alone++
			}
		}
	})
	// A function that takes an error of its read for "not there", and stores.
	runs := 0
	err = c.Database("data").Update(short(t), func(tx *Tx) error {
		runs++
		things := tx.Collection("things")
		if _, err := things.Get(short(t), "x"); err == nil && runs == 1 {
			t.Error("the read was not refused")
		}
		_, _ = things.Put(short(t), map[string]any{"_id": "x"})
		return nil
	})
	mu.Lock()
	wrote := alone
	mu.Unlock()
	if err != nil || runs != 2 || wrote != 0 {
		t.Fatalf("the function ran %d times, %d of its writes were sent outside a transaction, and Update returned %v", runs, wrote, err)
	}
	// The same where what the node refuses is a query: a function that reads with one and
	// takes its error for "nothing there".
	mu.Lock()
	expire = true
	mu.Unlock()
	runs = 0
	err = c.Database("data").Update(short(t), func(tx *Tx) error {
		runs++
		things := tx.Collection("things")
		for _, err := range things.Query("").All(short(t)) {
			if err == nil && runs == 1 {
				t.Error("the query was not refused")
			}
			break
		}
		_, _ = things.Put(short(t), map[string]any{"_id": "x"})
		return nil
	})
	mu.Lock()
	wrote = alone
	mu.Unlock()
	if err != nil || runs != 2 || wrote != 0 {
		t.Fatalf("with a query: the function ran %d times, %d of its writes were sent outside a transaction, and Update returned %v", runs, wrote, err)
	}
	// A program's own transaction: over, and it says so.
	mu.Lock()
	expire = true
	mu.Unlock()
	tx, err := c.Database("data").Begin(short(t))
	if err != nil {
		t.Fatal(err)
	}
	things := tx.Collection("things")
	if _, err := things.Get(short(t), "x"); !errors.Is(err, syngo.ErrTxExpired) {
		t.Fatalf("the read the node refused: %v", err)
	}
	if _, err := things.Put(short(t), map[string]any{"_id": "y"}); !errors.Is(err, syngo.ErrTxDone) {
		t.Fatalf("a write after the node said the transaction is over: %v", err)
	}
	if err := tx.Commit(short(t)); !errors.Is(err, syngo.ErrTxDone) {
		t.Fatalf("the commit after the node said the transaction is over: %v", err)
	}
	mu.Lock()
	defer mu.Unlock()
	if alone != 0 {
		t.Fatalf("%d writes were sent outside a transaction", alone)
	}
}

// What a node says beside an answer and is no position ends the session after that answer
// (doc/protocol.md): the answer stands, and nothing more of the transaction is sent on the
// session, neither a request nor its commit.
func TestATransactionWhoseSessionWasEndedSendsNothingMore(t *testing.T) {
	for _, ends := range []string{"a write", "the commit", "the rollback"} {
		cr := cluster3(t, "a", "b")
		c, err := cr.client(nil, "a")
		if err != nil {
			t.Fatal(err)
		}
		a := cr.nodes["a"]
		a.script(nil, func(req *wire.Request, resp *wire.Response) {
			if req.Op == wire.OpGet {
				resp.Position = []byte{9, 9, 9}
			}
		})
		tx, err := c.Database("data").Begin(short(t))
		if err != nil {
			t.Fatal(err)
		}
		things := tx.Collection("things")
		if _, err := things.Get(short(t), "x"); err != nil {
			t.Fatalf("the answer beside which the node said something unsound: %v", err)
		}
		switch ends {
		case "a write":
			_, err = things.Put(short(t), map[string]any{"_id": "y"})
		case "the commit":
			err = tx.Commit(short(t))
		default:
			tx.Rollback()
			err = fmt.Errorf("%w: the transaction is lost", ErrConnection)
		}
		if !errors.Is(err, ErrConnection) || !strings.Contains(err.Error(), "the transaction is lost") {
			t.Fatalf("%s after the session was ended: %v", ends, err)
		}
		puts, _ := a.seen(wire.OpPut)
		commits, _ := a.seen(wire.OpCommit)
		rollbacks, _ := a.seen(wire.OpRollback)
		if puts != 0 || commits != 0 || rollbacks != 0 {
			t.Fatalf("%s was sent on a session that was ended", ends)
		}
		tx.Rollback()
	}
}

// What a node answers and is no answer of the protocol ends the session, and is no reason to
// run an Update's function again: every node would be asked the same, and answer the same.
func TestAnUpdateDoesNotRunAgainAfterWhatIsNoAnswer(t *testing.T) {
	cr := cluster3(t, "a", "b")
	c, err := cr.client(nil, "a")
	if err != nil {
		t.Fatal(err)
	}
	for _, n := range cr.nodes {
		n.script(nil, func(req *wire.Request, resp *wire.Response) {
			if req.Op == wire.OpPut {
				// An answer of another kind than what was asked.
				*resp = wire.Response{Result: wire.ResultNames, Names: []string{"things"}}
			}
		})
	}
	runs := 0
	err = c.Database("data").Update(short(t), func(tx *Tx) error {
		runs++
		_, err := tx.Collection("things").Put(short(t), map[string]any{"_id": "a"})
		return err
	})
	if runs != 1 || err == nil {
		t.Fatalf("the function ran %d times, and Update returned %v", runs, err)
	}
}

// A later list told to a session while a transaction holds it is asked for when the session
// is next taken, whoever takes it: a program that works in transactions alone learns of it.
func TestALaterListToldInsideATransactionIsAskedFor(t *testing.T) {
	cr := cluster3(t, "a")
	c, err := cr.client(nil, "a")
	if err != nil {
		t.Fatal(err)
	}
	a := cr.nodes["a"]
	tells := true
	a.script(nil, func(req *wire.Request, resp *wire.Response) {
		switch {
		case req.Op == wire.OpNodes:
			*resp = wire.Response{Result: wire.ResultNodes, Nodes: cr.list()}
		case req.Op == wire.OpPut && tells:
			tells = false
			resp.NodesRevision = cr.revision + 5
		}
	})
	for range 3 {
		err := c.Database("data").Update(short(t), func(tx *Tx) error {
			_, err := tx.Collection("things").Put(short(t), map[string]any{"_id": "a"})
			return err
		})
		if err != nil {
			t.Fatal(err)
		}
	}
	if asked, _ := a.seen(wire.OpNodes); asked != 1 {
		t.Fatalf("a later list told inside a transaction was asked for %d times by a program of transactions alone", asked)
	}
}

// A request of a transaction that the function's own, shorter time ended is the function's to
// answer for: the session is lost, and the Update does not run the function again.
func TestAnUpdateWhoseFunctionGaveUpDoesNotRunAgain(t *testing.T) {
	cr := cluster3(t, "a", "b")
	c, err := cr.client(nil, "a")
	if err != nil {
		t.Fatal(err)
	}
	a := cr.nodes["a"]
	runs := 0
	err = c.Database("data").Update(context.Background(), func(tx *Tx) error {
		runs++
		a.mute(true)
		brief, stop := context.WithTimeout(context.Background(), 200*time.Millisecond)
		defer stop()
		_, err := tx.Collection("things").Put(brief, map[string]any{"_id": "a"})
		return err
	})
	if runs != 1 || !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("the function ran %d times, and Update returned %v", runs, err)
	}
}

// A client that sends nothing asks for the list at half the idle time its welcome states, on
// one session: what it asks itself is not counted as the program's, and the session it asks
// on is not left to grow old.
func TestASilentClientAsksAtHalfTheIdleTimeOnOneSession(t *testing.T) {
	cr := cluster3(t, "a")
	cr.idle = 1
	a := cr.nodes["a"]
	a.script(nil, func(req *wire.Request, resp *wire.Response) {
		if req.Op == wire.OpNodes {
			*resp = wire.Response{Result: wire.ResultNodes, Nodes: cr.list()}
		}
	})
	if _, err := cr.client(nil, "a"); err != nil {
		t.Fatal(err)
	}
	// Four half idle times pass in 2 seconds; counting what it asked as the program's, the
	// client would have asked twice.
	time.Sleep(2300 * time.Millisecond)
	asked, _ := a.seen(wire.OpNodes)
	a.mu.Lock()
	sessions := len(a.hellos)
	a.mu.Unlock()
	if asked < 3 || sessions != 1 {
		t.Fatalf("in a little over four half idle times a silent client asked for the list %d times, on %d sessions", asked, sessions)
	}
}

// An address that leads elsewhere (another cluster, founded anew) is shown to the program
// once, and the client does not stay there: of its welcome the client takes nothing, neither
// a measure of the way nor its ticket, and its own look never makes it the node asked first.
func TestAnAddressThatLeadsElsewhereIsNeverAskedFirst(t *testing.T) {
	cr := cluster3(t, "a", "b", "z")
	cr.order = []string{"a", "b"}
	z := cr.nodes["z"]
	z.script(func(*wire.Hello) (wire.Welcome, *wire.Error) {
		w := cr.welcome(z)
		w.Cluster, w.Ticket = otherCluster, "the ticket of another cluster"
		return w, nil
	}, nil)
	c, err := cr.client(nil, "a", "b", "z")
	if err != nil {
		t.Fatal(err)
	}
	// With the others set aside for a moment, the stray address is asked: the program is shown
	// where it leads, once, and the request after it is served by a node of the cluster.
	c.mu.Lock()
	for _, p := range c.places {
		p.aside = p.addr.address != z.address()
		p.idle = closeAll(p.idle)
	}
	c.mu.Unlock()
	if err := c.Ping(short(t)); !errors.Is(err, ErrOtherCluster) {
		t.Fatalf("the stray address, asked: %v", err)
	}
	if err := c.Ping(short(t)); err != nil {
		t.Fatalf("the request after the stray address was shown: %v", err)
	}
	c.mu.Lock()
	for _, p := range c.places {
		p.aside = false
	}
	c.mu.Unlock()
	// The client's looks: each tries one other place, in turn.
	for range 4 {
		c.turn(time.Second)
	}
	c.mu.Lock()
	var stray *place
	for _, p := range c.places {
		if p.addr.address == z.address() {
			stray = p
		}
	}
	trip, isAside, first, ticket := stray.trip, stray.aside, c.cl.preferred, c.ticket
	c.mu.Unlock()
	if len(z.hellos) == 0 {
		t.Fatal("the stray address was never tried")
	}
	if trip != 0 || !isAside || first == stray || ticket == "the ticket of another cluster" {
		t.Fatalf("of an address that leads elsewhere the client holds: a way of %v, set aside %v, asked first %v, ticket %q", trip, isAside, first == stray, ticket)
	}
	for range 3 {
		if err := c.Ping(short(t)); err != nil {
			t.Fatalf("a request while a stray address is among the given: %v", err)
		}
	}
	// Asked when no other serves, it shows the program where it leads.
	cr.nodes["a"].stop()
	cr.nodes["b"].stop()
	if err := c.Ping(short(t)); !errors.Is(err, ErrOtherCluster) {
		t.Fatalf("with the stray address alone: %v", err)
	}
}

// Nothing tells two Servers apart: several addresses that lead to Servers are refused, where
// they would be taken for one and a program would read at one what it wrote at the other.
func TestSeveralAddressesOfServersAreRefused(t *testing.T) {
	cr := cluster3(t, "s1", "s2")
	for _, n := range cr.nodes {
		n.script(func(*wire.Hello) (wire.Welcome, *wire.Error) {
			w := cr.welcome(n)
			w.Cluster, w.Generation, w.GenerationNumber, w.Nodes, w.Position = nil, nil, 0, wire.NodeList{}, nil
			return w, nil
		}, nil)
	}
	if c, err := cr.client(nil, "s1", "s2"); err == nil || c != nil || !strings.Contains(err.Error(), "a Server has one address") {
		t.Fatalf("given two Servers: %v", err)
	}
	// One Server, one address: as ever.
	c, err := cr.client(nil, "s1")
	if err != nil {
		t.Fatal(err)
	}
	if err := c.Ping(short(t)); err != nil {
		t.Fatal(err)
	}
}

// A later list that the node does not have, though it told of one, is asked for once: not
// after every request, and not for the life of the client.
func TestALaterListANodeDoesNotHaveIsAskedForOnce(t *testing.T) {
	cr := cluster3(t, "a")
	c, err := cr.client(nil, "a")
	if err != nil {
		t.Fatal(err)
	}
	a := cr.nodes["a"]
	tells := true
	a.script(nil, func(req *wire.Request, resp *wire.Response) {
		switch {
		case req.Op == wire.OpNodes:
			*resp = wire.Response{Result: wire.ResultNodes, Nodes: cr.list()}
		case tells:
			tells = false
			resp.NodesRevision = cr.revision + 5
		}
	})
	things := c.Database("data").Collection("things")
	for range 5 {
		if _, err := things.Get(short(t), "x"); err != nil {
			t.Fatal(err)
		}
	}
	if asked, _ := a.seen(wire.OpNodes); asked != 1 {
		t.Fatalf("a later list the node told of once, and does not have, was asked for %d times in five requests", asked)
	}
}

// Many goroutines on one client of a cluster while a node dies and the client's own look
// runs: for the race detector, and every request is served or fails as a request may.
func TestManyGoroutinesWhileANodeDies(t *testing.T) {
	cr := cluster3(t, "a", "b", "c")
	cr.idle = 1
	for _, n := range cr.nodes {
		n.script(nil, func(req *wire.Request, resp *wire.Response) {
			if req.Op == wire.OpNodes {
				*resp = wire.Response{Result: wire.ResultNodes, Nodes: cr.list()}
			}
		})
	}
	c, err := cr.client(nil, "a")
	if err != nil {
		t.Fatal(err)
	}
	things := c.Database("data").Collection("things")
	var wg sync.WaitGroup
	end := time.Now().Add(1500 * time.Millisecond)
	for g := range 8 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for time.Now().Before(end) {
				if g%2 == 0 {
					_, err := things.Get(short(t), "x")
					if err != nil {
						t.Errorf("a read while a node died: %v", err)
						return
					}
					continue
				}
				_ = c.Database("data").Update(short(t), func(tx *Tx) error {
					_, err := tx.Collection("things").Put(short(t), map[string]any{"_id": "a"})
					return err
				})
			}
		}()
	}
	time.Sleep(400 * time.Millisecond)
	cr.nodes["a"].stop()
	wg.Wait()
}

// closeAll closes connections that waited, and returns none.
func closeAll(idle []*conn) []*conn {
	for _, cn := range idle {
		_ = cn.nc.Close()
	}
	return nil
}

// A place that answered in a turn of the client's look and is nearer than the node asked
// first becomes the node asked first, and what waited at the other is let go.
func TestTheClientsLookPrefersANearerNodeThatAnswered(t *testing.T) {
	cr := cluster3(t, "a", "b")
	c, err := cr.client(nil, "a")
	if err != nil {
		t.Fatal(err)
	}
	c.mu.Lock()
	for _, p := range c.places {
		if p.name == "a" {
			c.cl.preferred, p.trip = p, time.Second
		} else {
			p.trip = 0
		}
	}
	c.mu.Unlock()
	c.turn(time.Second)
	c.mu.Lock()
	defer c.mu.Unlock()
	for _, p := range c.places {
		switch {
		case p.name == "b" && (c.cl.preferred != p || p.trip == 0 || p.trip >= time.Second):
			t.Fatalf("the nearer node that answered: asked first %v, a way of %v", c.cl.preferred == p, p.trip)
		case p.name == "a" && len(p.idle) != 0:
			t.Fatalf("%d sessions still wait at the node that is asked first no more", len(p.idle))
		}
	}
}
