package syngodrv

import (
	"context"
	"encoding/binary"
	"errors"
	"io"
	"math"
	"net"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/syngodb/syngodrv/wire"
)

// The tests of this file play a server that lies, on the far end of each connection the driver
// makes. The rule they hold the driver to: such a peer can make a call return an error, and
// nothing worse.

// honest10D is the welcome of a server that says what a real one says.
var honest10D = wire.Welcome{Protocol: 1, ServerVersion: "7.0.0", Role: wire.RoleAdmin, MaxFrame: wire.MaxFrame, MaxMessage: 32 << 20, IdleSeconds: 300, MaxCursors: 16}

// far10D keeps the far ends of the connections a test made, to hang them up when a call of
// the driver has to be let go.
type far10D struct {
	mu   sync.Mutex
	ends []net.Conn
}

func (f *far10D) add(nc net.Conn) {
	f.mu.Lock()
	f.ends = append(f.ends, nc)
	f.mu.Unlock()
}

func (f *far10D) hangUp() {
	f.mu.Lock()
	defer f.mu.Unlock()
	for _, nc := range f.ends {
		_ = nc.Close()
	}
}

// connect10D connects a client whose connections are pipes. The far end of each takes the
// hello and is then handed to answer, which says what the server says from there on.
func connect10D(t *testing.T, ctx context.Context, pool int, answer func(far net.Conn, in *wire.Reader)) (*Client, *far10D, error) {
	t.Helper()
	fars := &far10D{}
	t.Cleanup(fars.hangUp)
	dial := func(context.Context) (net.Conn, error) {
		near, far := net.Pipe()
		fars.add(far)
		go func() {
			in := wire.NewReader(far)
			if kind, _, _, err := in.Next(); err != nil || kind != wire.KindHello {
				return
			}
			answer(far, in)
		}()
		return near, nil
	}
	c, err := Connect(ctx, "syngodb://192.0.2.1:9", Login("ann", "a password"), Connections(pool), Through(dial))
	if c != nil {
		t.Cleanup(func() { _ = c.Close() })
	}
	return c, fars, err
}

// liar10D connects a client to a server that welcomes it and then serves as serve says.
func liar10D(t *testing.T, pool int, welcome wire.Welcome, serve func(far net.Conn, in *wire.Reader)) (*Client, *far10D) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	c, fars, err := connect10D(t, ctx, pool, func(far net.Conn, in *wire.Reader) {
		if wire.Send(far, wire.LoginFrame, wire.KindWelcome, 0, welcome.Append(wire.Begin(nil))) != nil {
			return
		}
		in.Limits(wire.MaxFrame, 64<<20)
		serve(far, in)
	})
	if err != nil {
		t.Fatalf("the premise of this test does not hold: the client did not connect: %v", err)
	}
	return c, fars
}

// say10D sends an answer under a number.
func say10D(far net.Conn, number uint64, resp wire.Response) error {
	return wire.Send(far, wire.MaxFrame, wire.KindResponse, number, resp.Append(wire.Begin(nil)))
}

// within10D runs a call and waits for it no longer than a time.
func within10D(d time.Duration, call func() error) (err error, returned bool) {
	done := make(chan error, 1)
	go func() { done <- call() }()
	select {
	case err = <-done:
		return err, true
	case <-time.After(d):
		return nil, false
	}
}

// A request is answered by an answer of its kind. A server that answers a count with "done",
// or a write with "done", has not answered: the caller must get an error. What the caller
// must never get is the answer the connection held from the request before, which on a pooled
// connection was another caller's.
func TestAttack10DAnAnswerOfAnotherKindIsTakenForTheAnswer(t *testing.T) {
	c, _ := liar10D(t, 1, honest10D, func(far net.Conn, in *wire.Reader) {
		seen := map[wire.Op]int{}
		var req wire.Request
		for {
			kind, number, payload, err := in.Next()
			if err != nil || kind != wire.KindRequest || !req.Decode(payload) {
				return
			}
			seen[req.Op]++
			resp := wire.Response{Result: wire.ResultDone}
			if seen[req.Op] == 1 {
				// The first request of each kind is answered as a server answers it.
				switch req.Op {
				case wire.OpCount:
					resp = wire.Response{Result: wire.ResultNumber, Number: 42}
				case wire.OpExists:
					resp = wire.Response{Result: wire.ResultFound, Found: true}
				case wire.OpPut:
					resp = wire.Response{Result: wire.ResultStored, Stored: []string{"the first document"}}
				case wire.OpQuery:
					resp = wire.Response{Result: wire.ResultBatch, Batch: wire.Batch{Documents: []wire.Document{{ID: "a", JSON: []byte(`{"_id":"a","of":"the first caller"}`)}}}}
				}
			}
			if say10D(far, number, resp) != nil {
				return
			}
		}
	})
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	db := c.Database("shop")

	if n, err := db.Collection("orders").Count(ctx); err != nil || n != 42 {
		t.Fatalf("the premise of this test does not hold: the first count is %d, %v", n, err)
	}
	if n, err := db.Collection("invoices").Count(ctx); err == nil {
		t.Errorf("a count that the server answered with \"done\" is taken for answered: %d documents, which is the number the connection gave the caller before", n)
	}

	if found, err := db.Collection("orders").Exists(ctx, "one"); err != nil || !found {
		t.Fatalf("the premise of this test does not hold: the first document is there %v, %v", found, err)
	}
	if found, err := db.Collection("invoices").Exists(ctx, "another"); err == nil {
		t.Errorf("a question the server answered with \"done\" is taken for answered: the document is there %v, as the connection told the caller before", found)
	}

	if id, err := db.Collection("orders").Put(ctx, map[string]any{"n": 1}); err != nil || id != "the first document" {
		t.Fatalf("the premise of this test does not hold: the first write is %q, %v", id, err)
	}
	if id, err := db.Collection("invoices").Put(ctx, map[string]any{"n": 2}); err == nil {
		t.Errorf("a write that the server answered with \"done\" and no identifier is taken for stored under %q, which is the document of the caller before", id)
	}

	if docs, err := db.Collection("orders").Where().Slice(ctx); err != nil || len(docs) != 1 {
		t.Fatalf("the premise of this test does not hold: the first query answers %d documents, %v", len(docs), err)
	}
	if docs, err := db.Collection("invoices").Where().Slice(ctx); err == nil && len(docs) != 0 {
		t.Errorf("a query that the server answered with \"done\" is taken for answered by %d documents of the answer before: the first reads %q", len(docs), docs[0].String())
	} else if err == nil {
		t.Errorf("a query that the server answered with \"done\" is taken for answered, by no document")
	}
}

// The identifiers of a write come back one for each document, in the order given. A server
// that sends more, or none, has not answered the write that was asked.
func TestAttack10DIdentifiersThatNoDocumentWasSentFor(t *testing.T) {
	c, _ := liar10D(t, 1, honest10D, func(far net.Conn, in *wire.Reader) {
		var req wire.Request
		for {
			kind, number, payload, err := in.Next()
			if err != nil || kind != wire.KindRequest || !req.Decode(payload) {
				return
			}
			resp := wire.Response{Result: wire.ResultDone}
			switch req.Op {
			case wire.OpPutBatch:
				resp = wire.Response{Result: wire.ResultStored, Stored: []string{"a", "b", "c", "d", "e"}}
			case wire.OpPut:
				resp = wire.Response{Result: wire.ResultStored}
			}
			if say10D(far, number, resp) != nil {
				return
			}
		}
	})
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	orders := c.Database("shop").Collection("orders")
	if ids, err := orders.PutMany(ctx, []any{map[string]any{"n": 1}, map[string]any{"n": 2}}); err == nil && len(ids) != 2 {
		t.Errorf("two documents were sent and the server answered with %d identifiers: the driver hands them all to the program, %q, and no error", len(ids), ids)
	}
	if id, err := orders.Put(ctx, map[string]any{"n": 3}); err == nil && id == "" {
		t.Errorf("a write the server answered with no identifier at all is reported as stored, under the identifier %q", id)
	}
}

// A restore is done when the server answered its end with "done". A server that answers a part
// of it with the report of an import has not restored anything, and the driver must not stop
// there, send no end, and tell the program that the database is restored.
func TestAttack10DARestoreThatWasNeverEndedIsReportedDone(t *testing.T) {
	ended := make(chan struct{}, 1)
	c, _ := liar10D(t, 1, honest10D, func(far net.Conn, in *wire.Reader) {
		var req wire.Request
		for {
			kind, number, payload, err := in.Next()
			if err != nil || kind != wire.KindRequest || !req.Decode(payload) {
				return
			}
			resp := wire.Response{Result: wire.ResultDone}
			switch req.Op {
			case wire.OpPart:
				resp = wire.Response{Result: wire.ResultReport}
			case wire.OpEnd:
				if !req.Abandon {
					ended <- struct{}{}
				}
			}
			if say10D(far, number, resp) != nil {
				return
			}
		}
	})
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	err := c.Restore(ctx, "shop", strings.NewReader(strings.Repeat("what is restored. ", 60)))
	select {
	case <-ended:
	default:
		if err == nil {
			t.Errorf("the restore is reported as done, and the driver never sent its end: the server answered a part with the report of an import, and the driver took the upload for over")
		}
	}
}

// A document is JSON text, and has an identifier. What a server sends as a document and is
// neither must not reach the program as a document that was read, with no error.
func TestAttack10DADocumentThatIsNoDocument(t *testing.T) {
	c, _ := liar10D(t, 1, honest10D, func(far net.Conn, in *wire.Reader) {
		var req wire.Request
		for {
			kind, number, payload, err := in.Next()
			if err != nil || kind != wire.KindRequest || !req.Decode(payload) {
				return
			}
			resp := wire.Response{Result: wire.ResultDocument}
			if req.Get.ID == "no json" {
				resp.Document = wire.Document{ID: "no json", JSON: []byte("\x00\xff{ this is not JSON")}
			}
			if say10D(far, number, resp) != nil {
				return
			}
		}
	})
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	orders := c.Database("shop").Collection("orders")
	// A text that is no JSON is not looked for: the server checked the document when it was
	// stored, and the driver does not read every document of every answer a second time. (The
	// reader asked for it, and left it to the owner as a question of price.)
	if doc, err := orders.Get(ctx, "nothing"); err == nil {
		t.Errorf("a document of nothing is handed to the program as read: its identifier is %q and its text %q", doc.ID(), doc.String())
	}
}

// listen10D listens on a port of the loopback address that the system chose, and never on one
// of the ports this machine keeps for other things.
func listen10D(t *testing.T) net.Listener {
	t.Helper()
	for {
		l, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatalf("no port to listen on: %v", err)
		}
		switch l.Addr().(*net.TCPAddr).Port {
		case 41173, 41415, 43141, 43173:
			_ = l.Close()
			continue
		}
		t.Cleanup(func() { _ = l.Close() })
		return l
	}
}

// A call returns when its context ends. A server that welcomes a client and then reads nothing
// leaves a request that is longer than the network holds half written: the driver must give
// the write up when the caller's time is over, as it gives up the wait for an answer.
func TestAttack10DARequestTheServerDoesNotReadOutlivesItsContext(t *testing.T) {
	l := listen10D(t)
	fars := &far10D{}
	t.Cleanup(fars.hangUp)
	go func() {
		for {
			nc, err := l.Accept()
			if err != nil {
				return
			}
			fars.add(nc)
			go func() {
				if tc, ok := nc.(*net.TCPConn); ok {
					_ = tc.SetReadBuffer(32 << 10)
				}
				in := wire.NewReader(nc)
				if kind, _, _, err := in.Next(); err != nil || kind != wire.KindHello {
					return
				}
				welcome := honest10D
				welcome.MaxMessage = 64 << 20
				_ = wire.Send(nc, wire.LoginFrame, wire.KindWelcome, 0, welcome.Append(wire.Begin(nil)))
				// From here on the server reads nothing and says nothing.
			}()
		}
	}()
	dial := func(ctx context.Context) (net.Conn, error) {
		var d net.Dialer
		nc, err := d.DialContext(ctx, "tcp", l.Addr().String())
		if err == nil {
			_ = nc.(*net.TCPConn).SetWriteBuffer(32 << 10)
		}
		return nc, err
	}
	begin, stop := context.WithTimeout(context.Background(), 10*time.Second)
	defer stop()
	c, err := Connect(begin, "syngodb://192.0.2.1:9", Login("ann", "a password"), Connections(1), Through(dial))
	if err != nil {
		t.Fatalf("the premise of this test does not hold: the client did not connect: %v", err)
	}
	defer c.Close()

	large := map[string]any{"text": strings.Repeat("x", 16<<20)}
	ctx, cancel := context.WithTimeout(context.Background(), 300*time.Millisecond)
	defer cancel()
	began := time.Now()
	// The driver gives a request it has cancelled five seconds to be answered: the call is
	// given that, and as long again.
	err, returned := within10D(2*cancelGrace, func() error {
		_, err := c.Database("shop").Collection("orders").Put(ctx, large)
		return err
	})
	switch {
	case !returned:
		t.Errorf("the context of the write ended after 300 ms and the call has not returned %v later: the server does not read, the request is half written, and nothing ends the write", time.Since(began).Round(time.Second))
		fars.hangUp()
	case err == nil:
		t.Errorf("a write the server never read is reported as done")
	}
}

// Connect returns when its context ends. A program that gives up on a server (it is shutting
// down, its user pressed a key) cancels the context: an address where something takes the hello
// and never answers must not hold it for the half minute the driver gives a welcome.
func TestAttack10DAConnectThatIsCancelledWaitsForTheWelcomeAllTheSame(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	time.AfterFunc(200*time.Millisecond, cancel)
	began := time.Now()
	err, returned := within10D(8*time.Second, func() error {
		c, _, err := connect10D(t, ctx, 1, func(far net.Conn, in *wire.Reader) {
			// What answers here took the hello and says nothing.
			_, _ = io.Copy(io.Discard, far)
		})
		if c != nil {
			_ = c.Close()
		}
		return err
	})
	switch {
	case !returned:
		t.Errorf("the context of Connect was cancelled after 200 ms and Connect has not returned %v later: it waits for the welcome until its own half minute is over (or until the deadline of the context, when the context has one that lies further away)", time.Since(began).Round(time.Second))
	case err == nil:
		t.Errorf("Connect returned a client of a server that never welcomed it")
	}
}

// A call returns when its context ends. A client changes its own password when nothing else
// of it is under way, and what comes meanwhile waits for the change: but one request that a
// server never answers, of a caller who set no limit, must not hold the change past its
// context, nor every other caller past theirs.
func TestAttack10DOneSilentAnswerHoldsEveryCallerPastItsContext(t *testing.T) {
	silent := make(chan struct{}, 1)
	c, fars := liar10D(t, 4, honest10D, func(far net.Conn, in *wire.Reader) {
		var req wire.Request
		for {
			kind, number, payload, err := in.Next()
			if err != nil || kind != wire.KindRequest || !req.Decode(payload) {
				return
			}
			if req.Op == wire.OpCount {
				// Taken, and never answered.
				silent <- struct{}{}
				continue
			}
			if say10D(far, number, wire.Response{Result: wire.ResultDone}) != nil {
				return
			}
		}
	})
	// One caller waits for an answer, with no limit of its own: that is its right.
	go func() { _, _ = c.Database("shop").Collection("orders").Count(context.Background()) }()
	select {
	case <-silent:
	case <-time.After(10 * time.Second):
		t.Fatal("the premise of this test does not hold: the count did not reach the server")
	}
	type result struct {
		who string
		err error
	}
	done := make(chan result, 2)
	began := time.Now()
	go func() {
		ctx, cancel := context.WithTimeout(context.Background(), 300*time.Millisecond)
		defer cancel()
		done <- result{"the change of the password", c.SetPassword(ctx, "a password", "another")}
	}()
	go func() {
		// A moment later, so that the change is already waiting.
		time.Sleep(100 * time.Millisecond)
		ctx, cancel := context.WithTimeout(context.Background(), 300*time.Millisecond)
		defer cancel()
		done <- result{"a ping of another caller", c.Ping(ctx)}
	}()
	returned := map[string]bool{}
	for limit := time.After(2 * cancelGrace); len(returned) < 2; {
		select {
		case r := <-done:
			returned[r.who] = true
			continue
		case <-limit:
		}
		break
	}
	for _, who := range []string{"the change of the password", "a ping of another caller"} {
		if !returned[who] {
			t.Errorf("%s had a context of 300 ms and has not returned %v later: it waits behind a request of somebody else that the server never answers", who, time.Since(began).Round(time.Second))
		}
	}
	fars.hangUp()
}

// A call returns when its context ends. View and Update end their transaction with a rollback
// that is sent without the caller's context, so that it leaves even when the context is over:
// a server that takes it and never answers must not hold the caller for ever.
func TestAttack10DARollbackWaitsForEverOnASilentServer(t *testing.T) {
	c, fars := liar10D(t, 1, honest10D, func(far net.Conn, in *wire.Reader) {
		var req wire.Request
		for {
			kind, number, payload, err := in.Next()
			if err != nil || kind != wire.KindRequest || !req.Decode(payload) {
				return
			}
			if req.Op != wire.OpBegin && req.Op != wire.OpPing {
				// Taken, and never answered.
				continue
			}
			if say10D(far, number, wire.Response{Result: wire.ResultDone}) != nil {
				return
			}
		}
	})
	ctx, cancel := context.WithTimeout(context.Background(), 300*time.Millisecond)
	defer cancel()
	began := time.Now()
	_, returned := within10D(2*cancelGrace, func() error {
		return c.Database("shop").View(ctx, func(tx *Tx) error { return nil })
	})
	if !returned {
		t.Errorf("the context of View ended after 300 ms and View has not returned %v later: its rollback waits for an answer with no limit of time at all", time.Since(began).Round(time.Second))
		fars.hangUp()
	}
}

// A call returns when its context ends. A loop over an answer that the program leaves early
// tells the server that nobody takes the rest: a server that takes that and never answers must
// not hold the program in the loop it has left.
func TestAttack10DAnAnswerThatIsGivenUpWaitsForEverOnASilentServer(t *testing.T) {
	c, fars := liar10D(t, 1, honest10D, func(far net.Conn, in *wire.Reader) {
		var req wire.Request
		for {
			kind, number, payload, err := in.Next()
			if err != nil || kind != wire.KindRequest || !req.Decode(payload) {
				return
			}
			if req.Op != wire.OpQuery {
				// Taken, and never answered.
				continue
			}
			first := wire.Response{Result: wire.ResultBatch, Batch: wire.Batch{Cursor: 7, Documents: []wire.Document{{ID: "a", JSON: []byte(`{"_id":"a"}`)}}}}
			if say10D(far, number, first) != nil {
				return
			}
		}
	})
	ctx, cancel := context.WithTimeout(context.Background(), 300*time.Millisecond)
	defer cancel()
	began := time.Now()
	_, returned := within10D(2*cancelGrace, func() error {
		for _, err := range c.Database("shop").Collection("orders").Where().All(ctx) {
			if err != nil {
				return err
			}
			break
		}
		return nil
	})
	if !returned {
		t.Errorf("the program left its loop over an answer, its context ended after 300 ms, and the loop has not returned %v later: the request that gives the answer up waits with no limit of time at all", time.Since(began).Round(time.Second))
		fars.hangUp()
	}
}

// A peer takes no memory without bound. The welcome says how long a message may be, and a
// server of 7.0.0 never says more than its largest document (256 MiB) and a little: a welcome
// that says four million terabytes is not believed, and an answer that is announced as half a
// terabyte is refused when it is announced, before any of it is taken.
//
// (As the reader wrote it, the test connected with a welcome of four million terabytes and
// looked at what the driver then took. The driver now refuses such a welcome: that is the
// first half. The second half is the reader's, with the most a welcome is believed for.)
func TestAttack10DAWelcomeThatAllowsEverythingIsBelieved(t *testing.T) {
	const announced, sent = 1 << 39, 32
	for name, lie := range map[string]func(w *wire.Welcome){
		"a message of nothing":           func(w *wire.Welcome) { w.MaxMessage = 0 },
		"a frame of one byte":            func(w *wire.Welcome) { w.MaxFrame = 1 },
		"a frame larger than a frame is": func(w *wire.Welcome) { w.MaxFrame = wire.MaxFrame + 1 },
	} {
		said := honest10D
		lie(&said)
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		c, _, err := connect10D(t, ctx, 1, func(far net.Conn, in *wire.Reader) {
			_ = wire.Send(far, wire.LoginFrame, wire.KindWelcome, 0, said.Append(wire.Begin(nil)))
		})
		cancel()
		if err == nil {
			_ = c.Close()
			t.Errorf("a welcome that says %s is believed", name)
		} else if !errors.Is(err, ErrProtocol) {
			t.Errorf("a welcome that says %s: %v", name, err)
		}
	}
	// A welcome that says four million terabytes is served, and not believed: the client
	// holds itself to its own bound (the owner, December 2, 2026: a later server that allows
	// more than a gibibyte must not be shut out, and a peer that lies must not be given the
	// client's memory). An answer announced as half a terabyte is refused when it is announced.
	welcome := honest10D
	welcome.MaxMessage = 1 << 62
	took := make(chan int, 1)
	c, fars := liar10D(t, 1, welcome, func(far net.Conn, in *wire.Reader) {
		kind, number, _, err := in.Next()
		if err != nil || kind != wire.KindRequest {
			return
		}
		// The answer is announced, and then comes for as long as the driver takes it.
		var announce [wire.HeaderSize + wire.AnnounceSize]byte
		binary.BigEndian.PutUint32(announce[:], wire.AnnounceSize)
		announce[4] = wire.KindResponse | 0x80
		binary.BigEndian.PutUint64(announce[5:], number)
		binary.BigEndian.PutUint64(announce[wire.HeaderSize:], announced)
		if _, err := far.Write(announce[:]); err != nil {
			return
		}
		frame := make([]byte, wire.HeaderSize+wire.MaxFrame)
		binary.BigEndian.PutUint32(frame, wire.MaxFrame)
		frame[4] = wire.KindResponse | 0x80
		binary.BigEndian.PutUint64(frame[5:], number)
		for n := 1; n <= sent; n++ {
			if _, err := far.Write(frame); err != nil {
				return
			}
		}
		took <- sent
	})
	done := make(chan error, 1)
	go func() { done <- c.Ping(context.Background()) }()
	select {
	case err := <-done:
		if err == nil {
			t.Errorf("a ping whose answer was announced as half a terabyte is reported as answered")
		}
	case n := <-took:
		t.Errorf("the welcome said a message may hold %d bytes, the answer to a ping was announced as %d GiB, and the driver has taken %d MiB of it into its memory and waits for the rest: it holds what its peer sends, up to a terabyte", uint64(welcome.MaxMessage), announced>>30, n)
		fars.hangUp()
	case <-time.After(60 * time.Second):
		t.Errorf("neither did the ping return nor did the answer pass")
		fars.hangUp()
	}
}

// What answers the hello is a welcome of the version that was offered, with limits that are
// limits, or a refusal whose code reaches the caller. Anything else is an error, and no client.
func TestAttack10DWhatIsNoWelcome(t *testing.T) {
	welcomed := func(change func(w *wire.Welcome)) func(far net.Conn, in *wire.Reader) {
		return func(far net.Conn, in *wire.Reader) {
			w := honest10D
			change(&w)
			_ = wire.Send(far, wire.LoginFrame, wire.KindWelcome, 0, w.Append(wire.Begin(nil)))
			_, _ = io.Copy(io.Discard, far)
		}
	}
	refused := func(code uint32) func(far net.Conn, in *wire.Reader) {
		return func(far net.Conn, in *wire.Reader) {
			_ = say10D(far, 0, wire.Response{Result: wire.ResultError, Error: wire.Error{Code: code, Message: "said by a server of later"}})
			_ = far.Close()
		}
	}
	for _, tc := range []struct {
		name   string
		answer func(far net.Conn, in *wire.Reader)
		check  func(t *testing.T, err error)
	}{
		{"version 0", welcomed(func(w *wire.Welcome) { w.Protocol = 0 }), nil},
		{"version 2", welcomed(func(w *wire.Welcome) { w.Protocol = 2 }), nil},
		{"the largest version", welcomed(func(w *wire.Welcome) { w.Protocol = math.MaxUint32 }), nil},
		{"a frame of nothing", welcomed(func(w *wire.Welcome) { w.MaxFrame = 0 }), nil},
		{"a code of the future", refused(999), func(t *testing.T, err error) {
			var said *ServerError
			if !errors.As(err, &said) || said.Code != 999 || !errors.Is(err, ErrServer) {
				t.Errorf("a refusal with the code 999 reads %v (%T): the code did not reach the caller", err, err)
			}
		}},
		{"the code 0", refused(0), nil},
		{"the largest code", refused(math.MaxUint32), func(t *testing.T, err error) {
			var said *ServerError
			if !errors.As(err, &said) || said.Code != math.MaxUint32 {
				t.Errorf("a refusal with the largest code reads %v (%T): the code did not reach the caller", err, err)
			}
		}},
		{"done in the place of a welcome", func(far net.Conn, in *wire.Reader) {
			_ = say10D(far, 0, wire.Response{Result: wire.ResultDone})
			_, _ = io.Copy(io.Discard, far)
		}, nil},
		{"an answer of HTTP", func(far net.Conn, in *wire.Reader) {
			_, _ = far.Write([]byte("HTTP/1.1 400 Bad Request\r\nContent-Type: text/plain\r\nConnection: close\r\n\r\n400 Bad Request"))
			_ = far.Close()
		}, nil},
		{"an alert of TLS", func(far net.Conn, in *wire.Reader) {
			_, _ = far.Write([]byte{0x15, 0x03, 0x03, 0x00, 0x02, 0x02, 0x28})
			_ = far.Close()
		}, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			began := time.Now()
			c, _, err := connect10D(t, ctx, 1, tc.answer)
			if err == nil || c != nil {
				t.Fatalf("Connect made a client of it (%v)", err)
			}
			if time.Since(began) > 4*time.Second {
				t.Errorf("Connect took %v to say so", time.Since(began).Round(time.Millisecond))
			}
			if tc.check != nil {
				tc.check(t, err)
			}
		})
	}
	// A welcome with fields of a later release is a welcome: they are passed over.
	t.Run("fields of the future", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		c, _, err := connect10D(t, ctx, 1, func(far net.Conn, in *wire.Reader) {
			msg := honest10D.Append(wire.Begin(nil))
			msg = append(msg, 0x98, 0x06, 0x01)                // field 99, a number
			msg = append(msg, 0xa2, 0x06, 0x03, 'a', 'b', 'c') // field 100, a text
			_ = wire.Send(far, wire.LoginFrame, wire.KindWelcome, 0, msg)
			_, _ = io.Copy(io.Discard, far)
		})
		if err != nil || c == nil {
			t.Fatalf("a welcome with two fields of the future is refused: %v", err)
		}
	})
}

// An answer belongs to the request whose number it carries, all 64 bits of it. An answer under
// a number that was never asked, or under the low half of the number that was, is nobody's.
func TestAttack10DAnAnswerUnderAnotherNumber(t *testing.T) {
	asked := make(chan uint64, 4)
	c, _ := liar10D(t, 1, honest10D, func(far net.Conn, in *wire.Reader) {
		for {
			kind, number, _, err := in.Next()
			if err != nil || kind != wire.KindRequest {
				return
			}
			asked <- number
			for _, lie := range []struct {
				number uint64
				says   int64
			}{{uint64(uint32(number)), 111}, {number + 1, 222}, {number - 1, 333}, {number | 1<<63, 444}, {0, 555}, {number, 7}} {
				if say10D(far, lie.number, wire.Response{Result: wire.ResultNumber, Number: lie.says}) != nil {
					return
				}
			}
		}
	})
	// The connection has lived long: its numbers are past 32 bits.
	c.mu.Lock()
	if len(c.places[0].idle) != 1 {
		c.mu.Unlock()
		t.Fatalf("the premise of this test does not hold: %d connections wait in the pool", len(c.places[0].idle))
	}
	c.places[0].idle[0].number = 1<<32 + 10
	c.mu.Unlock()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	for round := 1; round <= 2; round++ {
		n, err := c.Database("shop").Collection("orders").Count(ctx)
		number := <-asked
		if number != 1<<32+10+uint64(round) {
			t.Errorf("request %d of a connection whose last number was 1<<32+10 went out under %d", round, number)
		}
		if err != nil || n != 7 {
			t.Errorf("request %d was answered under five other numbers and then under its own, with 7: the driver says %d, %v", round, n, err)
		}
	}
}

// A frame that is cut in the middle while a caller waits ends with the caller's context, and
// the connection it came on is not handed to the next caller.
func TestAttack10DAFrameCutInTheMiddle(t *testing.T) {
	c, _ := liar10D(t, 1, honest10D, func(far net.Conn, in *wire.Reader) {
		kind, number, _, err := in.Next()
		if err != nil || kind != wire.KindRequest {
			return
		}
		var cut [wire.HeaderSize + 10]byte
		binary.BigEndian.PutUint32(cut[:], 100)
		cut[4] = wire.KindResponse
		binary.BigEndian.PutUint64(cut[5:], number)
		_, _ = far.Write(cut[:])
		_, _ = io.Copy(io.Discard, far)
	})
	ctx, cancel := context.WithTimeout(context.Background(), 300*time.Millisecond)
	defer cancel()
	began := time.Now()
	err, returned := within10D(2*cancelGrace, func() error { return c.Ping(ctx) })
	switch {
	case !returned:
		t.Fatalf("the context ended after 300 ms and the ping has not returned %v later", time.Since(began).Round(time.Second))
	case err == nil:
		t.Errorf("a ping whose answer was cut in the middle is reported as answered")
	case !errors.Is(err, context.DeadlineExceeded):
		t.Errorf("the ping ended with %v, and it was the caller's time that ended", err)
	}
	c.mu.Lock()
	waiting := len(c.places[0].idle)
	c.mu.Unlock()
	if waiting != 0 || len(c.slots) != 0 {
		t.Errorf("the connection whose frame was cut is kept: %d wait in the pool, %d places are taken", waiting, len(c.slots))
	}
}
