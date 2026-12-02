package syngodrv

import (
	"bytes"
	"context"
	"errors"
	"net"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/syngodb/syngo"
	"github.com/syngodb/syngodrv/wire"
)

// The tests of this file attack the second mends of the driver: the wait of a request for its
// interrupt, what an answer is held to beside its kind, the end of a transaction and of an
// upload, the client's own bound on a message, and what an error repeats of an address. They
// use the helpers of attack10d_test.go and attack10n_test.go.

// leaving10R is the near end of a connection, for the test below. The write it is armed for
// is held as a write is held by a peer that is slow to take it, and ends well at the very
// moment a time to write by that is past is set on the connection: the last bytes had left
// when the time was set. The time itself is not passed on, as it would not have touched a
// write that had ended.
type leaving10R struct {
	net.Conn
	armed, holding atomic.Bool
	// held is closed when the write is being held, and cut when the past time was set.
	held, cut chan struct{}
	once      sync.Once
}

func (w *leaving10R) Write(b []byte) (int, error) {
	if w.armed.CompareAndSwap(true, false) {
		w.holding.Store(true)
		close(w.held)
		select {
		case <-w.cut:
		case <-time.After(20 * time.Second):
		}
		w.holding.Store(false)
	}
	return w.Conn.Write(b)
}

func (w *leaving10R) SetWriteDeadline(at time.Time) error {
	if w.holding.Load() && !at.IsZero() && !at.After(time.Now()) {
		w.once.Do(func() { close(w.cut) })
		return nil
	}
	return w.Conn.SetWriteDeadline(at)
}

// When the context of a request ends while the request is being written, the driver ends the
// write and asks nobody to stop: there is nobody to ask, it says. It decides so by looking at
// the connection once, and acts a moment later. When the write ends well in between (the peer
// took the last bytes), the request has left whole, the server was never asked to stop it, and
// nothing bounds the wait for its answer: the call must still return a few seconds after its
// context ended, whatever the server does.
//
// The order of events is forced by the connection: the write ends when the past time is set.
func TestAttack10RAnInterruptThatFindsItsRequestLeavingAsksNobodyToStop(t *testing.T) {
	fars := &far10D{}
	t.Cleanup(fars.hangUp)
	var near *leaving10R
	var stops atomic.Int64
	dial := func(context.Context) (net.Conn, error) {
		plain, far := net.Pipe()
		fars.add(far)
		w := &leaving10R{Conn: plain, held: make(chan struct{}), cut: make(chan struct{})}
		near = w
		go func() {
			in := wire.NewReader(far)
			if kind, _, _, err := in.Next(); err != nil || kind != wire.KindHello {
				return
			}
			if wire.Send(far, wire.LoginFrame, wire.KindWelcome, 0, honest10D.Append(wire.Begin(nil))) != nil {
				return
			}
			in.Limits(wire.MaxFrame, 64<<20)
			for {
				kind, number, payload, err := in.Next()
				if err != nil {
					return
				}
				if kind == wire.KindCancel {
					stops.Add(1)
					continue
				}
				var req wire.Request
				if kind != wire.KindRequest || !req.Decode(payload) {
					return
				}
				if req.Op == wire.OpGet {
					// The request the test is about: the server takes it, and is silent.
					continue
				}
				if say10D(far, number, wire.Response{Result: wire.ResultDone}) != nil {
					return
				}
			}
		}()
		return w, nil
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	c, err := Connect(ctx, "syngodb://192.0.2.1:9", Login("ann", "a password"), Connections(1), Through(dial))
	if err != nil {
		t.Fatalf("the premise of this test does not hold: the client did not connect: %v", err)
	}
	t.Cleanup(func() { _ = c.Close() })
	things := c.Database("shop").Collection("things")
	asking, stop := context.WithCancel(context.Background())
	defer stop()
	w := near
	w.armed.Store(true)
	done := make(chan error, 1)
	go func() {
		_, err := things.Get(asking, "a")
		done <- err
	}()
	select {
	case <-w.held:
	case <-time.After(10 * time.Second):
		t.Fatalf("the premise of this test does not hold: the request was never written")
	}
	stop()
	select {
	case <-w.cut:
	case <-time.After(10 * time.Second):
		t.Fatalf("the premise of this test does not hold: the driver did not end the write of a request whose context ended")
	}
	select {
	case err := <-done:
		if err == nil {
			t.Errorf("a request the server never answered returned no error")
		}
	case <-time.After(cancelGrace + 4*time.Second):
		t.Errorf("the context ended as the last bytes of the request left: %d seconds later the call has not returned, the server was asked to stop %d times, and nothing ends the wait for the answer", int((cancelGrace+4*time.Second)/time.Second), stops.Load())
	}
}

// A rollback is how the driver leaves a transaction it gives up. When the server answers it
// with an error, nobody has said that the transaction is over: the connection must not go
// back to the pool, where the next caller's write would be made inside it.
func TestAttack10RARollbackAnsweredWithAnErrorKeepsItsConnection(t *testing.T) {
	var made, putOn atomic.Int64
	c, _ := liar10D(t, 1, honest10D, func(far net.Conn, in *wire.Reader) {
		mine := made.Add(1)
		serve10N(func(req *wire.Request) wire.Response {
			switch req.Op {
			case wire.OpRollback:
				return wire.Response{Result: wire.ResultError, Error: wire.Error{Code: wire.CodeInternal, Message: "the server failed to serve the request"}}
			case wire.OpPut:
				putOn.Store(mine)
				return wire.Response{Result: wire.ResultStored, Stored: []string{"x"}}
			}
			return wire.Response{Result: wire.ResultDone}
		})(far, in)
	})
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	db := c.Database("shop")
	tx, err := db.Begin(ctx)
	if err != nil {
		t.Fatalf("the premise of this test does not hold: the transaction did not begin: %v", err)
	}
	tx.Rollback()
	if _, err := db.Collection("things").Put(ctx, map[string]any{"n": 1}); err != nil {
		t.Fatalf("the premise of this test does not hold: the write of the next caller returned %v", err)
	}
	if putOn.Load() == 1 {
		t.Errorf("the rollback was answered with an error, and its connection went back to the pool: the write of the next caller travelled on it, into a transaction nobody ended")
	}
}

// A query that is limited here (Limit replaces whatever the text states) is answered with that
// many documents at the most. A server that sends more has not answered the query: the
// program is told so, and is not handed documents it did not ask for, without bound.
func TestAttack10RMoreDocumentsThanTheLimit(t *testing.T) {
	c, _ := liar10D(t, 1, honest10D, serve10N(func(req *wire.Request) wire.Response {
		switch req.Op {
		case wire.OpQuery:
			return wire.Response{Result: wire.ResultBatch, Batch: wire.Batch{Documents: []wire.Document{doc10N("a"), doc10N("b")}, Cursor: 7}}
		case wire.OpNext:
			return wire.Response{Result: wire.ResultBatch, Batch: wire.Batch{Documents: []wire.Document{doc10N("c"), doc10N("d"), doc10N("e")}}}
		}
		return wire.Response{Result: wire.ResultDone}
	}))
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	docs, err := c.Database("shop").Collection("things").Where().Limit(2).Slice(ctx)
	if err == nil && len(docs) > 2 {
		t.Errorf("a query limited to 2 documents was answered with %d, and the program was handed all of them with no error", len(docs))
	}
}

// A document that is asked for by its identifier is that document. A server that answers
// with another one has not answered: the program must not be handed the other document as
// the one it asked for.
func TestAttack10RADocumentOfAnotherIdentifier(t *testing.T) {
	c, _ := liar10D(t, 1, honest10D, serve10N(func(req *wire.Request) wire.Response {
		if req.Op == wire.OpGet {
			return wire.Response{Result: wire.ResultDocument, Document: doc10N("somebody else")}
		}
		return wire.Response{Result: wire.ResultDone}
	}))
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	doc, err := c.Database("shop").Collection("things").Get(ctx, "ann")
	if err == nil && doc.ID() != "ann" {
		t.Errorf("the document %q was asked for, and the document %q was handed over with no error", "ann", doc.ID())
	}
}

// The next part of an answer is pulled under the number the server gave the answer, and an
// answer that goes on goes on under that number. A server that says another number in the
// middle sends the driver to another answer (in a transaction, to one another loop is
// reading): the driver must not follow.
func TestAttack10RAnAnswerThatGoesOnUnderAnotherNumber(t *testing.T) {
	var followed atomic.Bool
	c, _ := liar10D(t, 1, honest10D, serve10N(func(req *wire.Request) wire.Response {
		switch req.Op {
		case wire.OpQuery:
			return wire.Response{Result: wire.ResultBatch, Batch: wire.Batch{Documents: []wire.Document{doc10N("a")}, Cursor: 7}}
		case wire.OpNext:
			if req.Cursor == 7 {
				return wire.Response{Result: wire.ResultBatch, Batch: wire.Batch{Documents: []wire.Document{doc10N("b")}, Cursor: 9}}
			}
			followed.Store(true)
			return wire.Response{Result: wire.ResultBatch, Batch: wire.Batch{Documents: []wire.Document{doc10N("of another answer")}}}
		}
		return wire.Response{Result: wire.ResultDone}
	}))
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	docs, err := c.Database("shop").Collection("things").Where().Slice(ctx)
	if err == nil || followed.Load() {
		t.Errorf("the answer 7 was said to go on as the answer 9: the driver pulled the answer 9 (%v) and returned %d documents and the error %v", followed.Load(), len(docs), err)
	}
}

// An import that is answered with its report before its end stopped at a line it refused:
// the report names the line. A report that names none, in answer to a part that is not the
// last, says that the import is over when the driver knows that it has not sent it whole: the
// program must not be told that its import was made.
func TestAttack10RAnImportEndedBeforeItWasSent(t *testing.T) {
	var parts atomic.Int64
	c, _ := liar10D(t, 1, honest10D, serve10N(func(req *wire.Request) wire.Response {
		if req.Op == wire.OpPart {
			parts.Add(1)
			return wire.Response{Result: wire.ResultReport, Report: wire.Report{Lines: 3, Documents: 3}}
		}
		return wire.Response{Result: wire.ResultDone}
	}))
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	lines := bytes.NewReader(bytes.Repeat([]byte(`{"_id":"a","n":1}`+"\n"), 40000))
	whole := lines.Len()
	report, err := c.Import(ctx, "shop", lines)
	if err == nil && lines.Len() > 0 {
		t.Errorf("an import of %d bytes was answered with a report that names no line after %d part(s): %d bytes were never sent, and the program was told of %d documents stored and of no error", whole, parts.Load(), lines.Len(), report.Documents)
	}
}

// How many documents a collection holds is a number that is not below zero. Nothing can
// check a count, except that it is one.
func TestAttack10RACountBelowNothing(t *testing.T) {
	c, _ := liar10D(t, 1, honest10D, serve10N(func(req *wire.Request) wire.Response {
		if req.Op == wire.OpCount || req.Op == wire.OpQuery {
			return wire.Response{Result: wire.ResultNumber, Number: -5}
		}
		return wire.Response{Result: wire.ResultDone}
	}))
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	things := c.Database("shop").Collection("things")
	if n, err := things.Count(ctx); err == nil && n < 0 {
		t.Errorf("a collection was said to hold %d documents, and the program was told so with no error", n)
	}
	if n, err := things.Where().Delete(ctx); err == nil && n < 0 {
		t.Errorf("a query was said to have removed %d documents, and the program was told so with no error", n)
	}
}

// An error never repeats a password. An address that gives one after the question mark, as
// the addresses of other databases do, holds no @: the refusal must not repeat it.
func TestAttack10RAPasswordAfterTheQuestionMarkIsRepeatedByTheError(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	for _, addr := range []string{
		"syngodbs://db.example.com:31415?user=ann&password=the-secret",
		"syngodb://db.example.com/shop?password=the-secret",
		"syngodb+unix:///run/syngodb/sock?database=shop&password=the-secret",
	} {
		_, err := Connect(ctx, addr)
		if err == nil {
			t.Fatalf("the premise of this test does not hold: %q was taken for an address", addr)
		}
		if strings.Contains(err.Error(), "the-secret") {
			t.Errorf("Connect: the error repeats the password of the address: %v", err)
		}
		if db, err := Open(ctx, addr); err == nil {
			_ = db.Close()
			t.Fatalf("the premise of this test does not hold: %q was taken for an address", addr)
		} else if strings.Contains(err.Error(), "the-secret") {
			t.Errorf("Open: the error repeats the password of the address: %v", err)
		}
	}
}

// A client that takes no message longer than its own bound (MaxMessage) is answered by an
// honest server with a document that is longer: the server knows nothing of the bound. That
// is an answer too large, and the program is told so. It is not a connection that died in
// the pool: the request is not sent a second time, to be answered the same way.
func TestAttack10RAnAnswerLongerThanTheClientTakes(t *testing.T) {
	fars := &far10D{}
	t.Cleanup(fars.hangUp)
	var gets atomic.Int64
	long := wire.Document{ID: "a", JSON: []byte(`{"s":"` + strings.Repeat("x", 2<<20) + `"}`)}
	dial := func(context.Context) (net.Conn, error) {
		near, far := net.Pipe()
		fars.add(far)
		go func() {
			in := wire.NewReader(far)
			if kind, _, _, err := in.Next(); err != nil || kind != wire.KindHello {
				return
			}
			if wire.Send(far, wire.LoginFrame, wire.KindWelcome, 0, honest10D.Append(wire.Begin(nil))) != nil {
				return
			}
			in.Limits(wire.MaxFrame, 64<<20)
			serve10N(func(req *wire.Request) wire.Response {
				if req.Op == wire.OpGet {
					gets.Add(1)
					return wire.Response{Result: wire.ResultDocument, Document: long}
				}
				return wire.Response{Result: wire.ResultDone}
			})(far, in)
		}()
		return near, nil
	}
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	c, err := Connect(ctx, "syngodb://192.0.2.1:9", Login("ann", "a password"), Connections(1), Through(dial), MaxMessage(1<<20))
	if err != nil {
		t.Fatalf("the premise of this test does not hold: the client did not connect: %v", err)
	}
	t.Cleanup(func() { _ = c.Close() })
	_, err = c.Database("shop").Collection("things").Get(ctx, "a")
	if err == nil {
		t.Fatalf("an answer of %d bytes was taken by a client that takes a megabyte in one message", len(long.JSON))
	}
	if !errors.Is(err, syngo.ErrTooLarge) && !errors.Is(err, wire.ErrTooLarge) {
		t.Errorf("an answer longer than the client takes is not reported as too large: %v (no connection to the server: %v)", err, errors.Is(err, ErrConnection))
	}
	if n := gets.Load(); n != 1 {
		t.Errorf("the request whose answer was too long was sent %d times", n)
	}
}

// client10R connects a client, with options of its own, to a server that welcomes it as a
// real one does and then answers every request as answer says. made counts the connections.
func client10R(t *testing.T, made *atomic.Int64, answer func(connection int64, req *wire.Request) wire.Response, options ...Option) *Client {
	t.Helper()
	fars := &far10D{}
	t.Cleanup(fars.hangUp)
	dial := func(context.Context) (net.Conn, error) {
		near, far := net.Pipe()
		fars.add(far)
		mine := made.Add(1)
		go func() {
			in := wire.NewReader(far)
			if kind, _, _, err := in.Next(); err != nil || kind != wire.KindHello {
				return
			}
			if wire.Send(far, wire.LoginFrame, wire.KindWelcome, 0, honest10D.Append(wire.Begin(nil))) != nil {
				return
			}
			in.Limits(wire.MaxFrame, 64<<20)
			serve10N(func(req *wire.Request) wire.Response { return answer(mine, req) })(far, in)
		}()
		return near, nil
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	c, err := Connect(ctx, "syngodb://192.0.2.1:9", append([]Option{Login("ann", "a password"), Connections(1), Through(dial)}, options...)...)
	if err != nil {
		t.Fatalf("the premise of this test does not hold: the client did not connect: %v", err)
	}
	t.Cleanup(func() { _ = c.Close() })
	return c
}

// An identifier is never empty: the driver refuses a document that has none, and a put that
// is answered with none. The identifiers of documents stored together, and the identifiers a
// query answers with, are held to the same.
func TestAttack10RIdentifiersThatAreEmpty(t *testing.T) {
	var made atomic.Int64
	c := client10R(t, &made, func(_ int64, req *wire.Request) wire.Response {
		switch req.Op {
		case wire.OpPutBatch:
			return wire.Response{Result: wire.ResultStored, Stored: make([]string, len(req.PutBatch.Documents))}
		case wire.OpQuery:
			return wire.Response{Result: wire.ResultBatch, Batch: wire.Batch{IDs: []string{"", "b", ""}}}
		}
		return wire.Response{Result: wire.ResultDone}
	})
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	things := c.Database("shop").Collection("things")
	if ids, err := things.PutMany(ctx, []any{map[string]any{"n": 1}, map[string]any{"n": 2}}); err == nil {
		t.Errorf("two documents stored together were answered with the identifiers %q, and the program was handed them with no error", ids)
	}
	if ids, err := things.Where().IDs(ctx); err == nil {
		t.Errorf("a query was answered with the identifiers %q, and the program was handed them with no error", ids)
	}
}

// The parts an upload travels in are the driver's own to size. A client that holds itself to
// messages shorter than the part the driver makes by habit (MaxMessage) still imports into an
// honest server: the parts are made to fit, and the driver does not refuse its own request.
func TestAttack10RAnUploadUnderTheClientsOwnBound(t *testing.T) {
	var made, taken atomic.Int64
	c := client10R(t, &made, func(_ int64, req *wire.Request) wire.Response {
		switch req.Op {
		case wire.OpPart:
			taken.Add(int64(len(req.Part)))
		case wire.OpEnd:
			if !req.Abandon {
				return wire.Response{Result: wire.ResultReport, Report: wire.Report{Lines: 10000, Documents: 10000}}
			}
		}
		return wire.Response{Result: wire.ResultDone}
	}, MaxMessage(64<<10))
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	lines := bytes.NewReader(bytes.Repeat([]byte(`{"_id":"a","n":1}`+"\n"), 10000))
	whole := int64(lines.Len())
	if _, err := c.Import(ctx, "shop", lines); err != nil || taken.Load() != whole {
		t.Errorf("an import of %d bytes by a client that takes and sends messages of 65536 bytes at the most: %d bytes reached the server, and the import returned: %v", whole, taken.Load(), err)
	}
}

// A commit the server stopped is followed by a rollback. When that rollback fails too, nobody
// has said that the transaction is over: the connection is closed, and the next caller's write
// travels on another.
func TestAttack10RACommitThatWasStoppedAndARollbackThatFails(t *testing.T) {
	var made, putOn atomic.Int64
	c := client10R(t, &made, func(mine int64, req *wire.Request) wire.Response {
		switch req.Op {
		case wire.OpCommit:
			return wire.Response{Result: wire.ResultError, Error: wire.Error{Code: wire.CodeCancelled, Message: "the server is closing"}}
		case wire.OpRollback:
			return wire.Response{Result: wire.ResultError, Error: wire.Error{Code: wire.CodeInternal, Message: "the server failed to serve the request"}}
		case wire.OpPut:
			putOn.Store(mine)
			return wire.Response{Result: wire.ResultStored, Stored: []string{"x"}}
		}
		return wire.Response{Result: wire.ResultDone}
	})
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	db := c.Database("shop")
	tx, err := db.Begin(ctx)
	if err != nil {
		t.Fatalf("the premise of this test does not hold: the transaction did not begin: %v", err)
	}
	if err := tx.Commit(ctx); err == nil || errors.Is(err, context.DeadlineExceeded) || errors.Is(err, context.Canceled) {
		t.Errorf("a commit the server stopped under a context that lives returned %v", err)
	}
	if _, err := db.Collection("things").Put(ctx, map[string]any{"n": 1}); err != nil {
		t.Fatalf("the premise of this test does not hold: the write of the next caller returned %v", err)
	}
	if putOn.Load() == 1 {
		t.Errorf("the commit was stopped and its rollback failed, and the connection went back to the pool: the write of the next caller travelled on it")
	}
}

// A bound of nothing or of less is no bound of the program's: the client takes what it takes
// by itself. A bound smaller than any message is held to a kibibyte. A request longer than
// the bound is refused before it is sent, as too large, and its connection goes on being used.
func TestAttack10RABoundOfNothingAndARequestLongerThanTheBound(t *testing.T) {
	long := wire.Document{ID: "a", JSON: []byte(`{"s":"` + strings.Repeat("x", 64<<10) + `"}`)}
	for _, bound := range []int64{0, -5} {
		var made atomic.Int64
		c := client10R(t, &made, func(_ int64, req *wire.Request) wire.Response {
			if req.Op == wire.OpGet {
				return wire.Response{Result: wire.ResultDocument, Document: long}
			}
			return wire.Response{Result: wire.ResultDone}
		}, MaxMessage(bound))
		ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
		if _, err := c.Database("shop").Collection("things").Get(ctx, "a"); err != nil {
			t.Errorf("with a bound of %d, an answer of 64 KiB was refused: %v", bound, err)
		}
		cancel()
	}
	var made, puts atomic.Int64
	c := client10R(t, &made, func(_ int64, req *wire.Request) wire.Response {
		if req.Op == wire.OpPut {
			puts.Add(1)
			return wire.Response{Result: wire.ResultStored, Stored: []string{"x"}}
		}
		return wire.Response{Result: wire.ResultDone}
	}, MaxMessage(1))
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	_, err := c.Database("shop").Collection("things").Put(ctx, map[string]any{"s": strings.Repeat("x", 2<<20)})
	t.Logf("the words of the refusal: %v", err)
	if !errors.Is(err, syngo.ErrTooLarge) || puts.Load() != 0 {
		t.Errorf("a request of 2 MiB under a bound that is held to a megabyte: sent %d times, and returned %v", puts.Load(), err)
	}
	if err := c.Ping(ctx); err != nil || made.Load() != 1 {
		t.Errorf("after the refusal the next request returned %v, and the client has made %d connections", err, made.Load())
	}
}

// Documents stored together travel in as many messages as it takes, inside one transaction:
// the driver cuts the set by what one message may hold. Under a bound of the client's own
// (MaxMessage) the set is cut to fit that bound, and the driver does not refuse a part it
// made itself.
func TestAttack10RDocumentsStoredTogetherUnderTheClientsOwnBound(t *testing.T) {
	var made, stored atomic.Int64
	c := client10R(t, &made, func(_ int64, req *wire.Request) wire.Response {
		if req.Op == wire.OpPutBatch {
			ids := make([]string, len(req.PutBatch.Documents))
			for i := range ids {
				ids[i] = "id" + strings.Repeat("x", 8)
			}
			stored.Add(int64(len(ids)))
			return wire.Response{Result: wire.ResultStored, Stored: ids}
		}
		return wire.Response{Result: wire.ResultDone}
	}, MaxMessage(32<<10))
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	docs := make([]any, 100)
	for i := range docs {
		docs[i] = map[string]any{"s": strings.Repeat("x", 600)}
	}
	ids, err := c.Database("shop").Collection("things").PutMany(ctx, docs)
	if err != nil || len(ids) != len(docs) {
		t.Errorf("100 documents of 600 bytes stored together by a client that sends messages of 32768 bytes at the most: %d reached the server, %d identifiers came back, and the call returned: %v", stored.Load(), len(ids), err)
	}
}
