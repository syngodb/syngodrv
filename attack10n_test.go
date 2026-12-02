package syngodrv

import (
	"bytes"
	"context"
	"errors"
	"io"
	"math/rand"
	"net"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/syngodb/syngo"
	"github.com/syngodb/syngodrv/wire"
)

// The tests of this file attack what was mended after the first reading of the driver: the
// table that holds an answer to the kind of its request, the lock around a change of password,
// the deadlines, and the end of an upload. They use the helpers of attack10d_test.go.

// serve10N answers every request of one connection as answer says, and passes over the frames
// that ask for a request to be stopped.
func serve10N(answer func(req *wire.Request) wire.Response) func(far net.Conn, in *wire.Reader) {
	return func(far net.Conn, in *wire.Reader) {
		for {
			kind, number, payload, err := in.Next()
			if err != nil {
				return
			}
			if kind == wire.KindCancel {
				continue
			}
			var req wire.Request
			if kind != wire.KindRequest || !req.Decode(payload) {
				return
			}
			if say10D(far, number, answer(&req)) != nil {
				return
			}
		}
	}
}

func doc10N(id string) wire.Document {
	return wire.Document{ID: id, JSON: []byte(`{"n":1}`)}
}

// The next part of the answer to a query is a batch. The table of answers takes a part of a
// stream for it as well, since one kind of request pulls both: a server that answers so must
// get the caller an error, and never the batch the connection held from the request before.
func TestAttack10NAStreamForAPullOfAQuery(t *testing.T) {
	var nexts atomic.Int64
	c, _ := liar10D(t, 1, honest10D, serve10N(func(req *wire.Request) wire.Response {
		switch req.Op {
		case wire.OpQuery:
			return wire.Response{Result: wire.ResultBatch, Batch: wire.Batch{Documents: []wire.Document{doc10N("a")}, Cursor: 7}}
		case wire.OpNext:
			if nexts.Add(1) == 1 {
				return wire.Response{Result: wire.ResultStream, Stream: wire.Stream{Data: []byte("what is no batch of documents")}}
			}
			return wire.Response{Result: wire.ResultBatch, Batch: wire.Batch{Documents: []wire.Document{doc10N("b")}}}
		}
		return wire.Response{Result: wire.ResultDone}
	}))
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	docs, err := c.Database("shop").Collection("things").Where().Slice(ctx)
	if err == nil {
		var ids []string
		for _, doc := range docs {
			ids = append(ids, doc.ID())
		}
		t.Errorf("the server answered the pull of a query with a part of a stream, and Slice returned no error and %d documents %q: the server sent two documents in all, and the batch of the request before was handed over a second time", len(docs), ids)
	}
}

// A page holds as many documents as were asked for, at the most. A server that answers a page
// of two with five must not have the five handed to the program as the page.
func TestAttack10NAPageWithMoreThanItsSize(t *testing.T) {
	c, _ := liar10D(t, 1, honest10D, serve10N(func(req *wire.Request) wire.Response {
		if req.Op == wire.OpQuery {
			return wire.Response{Result: wire.ResultBatch, Batch: wire.Batch{
				Documents: []wire.Document{doc10N("a"), doc10N("b"), doc10N("c"), doc10N("d"), doc10N("e")}, Cursor: 9, NextPage: "from here"}}
		}
		return wire.Response{Result: wire.ResultDone}
	}))
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	page, err := c.Database("shop").Collection("things").Where().Page(ctx, 2)
	if err == nil && len(page.Items) > 2 {
		t.Errorf("a page of 2 documents was asked for, the server answered 5 and an answer that goes on, and Page returned no error and %d documents", len(page.Items))
	}
}

// A query that asks for identifiers is answered with identifiers, and one that asks for
// documents with documents. A server that answers the one with the other has not answered:
// the program must not be told that the answer is empty.
func TestAttack10NDocumentsForAQueryThatAskedForIdentifiers(t *testing.T) {
	c, _ := liar10D(t, 1, honest10D, serve10N(func(req *wire.Request) wire.Response {
		if req.Op != wire.OpQuery {
			return wire.Response{Result: wire.ResultDone}
		}
		if req.Query.Answer == wire.AnswerIDs {
			return wire.Response{Result: wire.ResultBatch, Batch: wire.Batch{Documents: []wire.Document{doc10N("a"), doc10N("b"), doc10N("c")}}}
		}
		return wire.Response{Result: wire.ResultBatch, Batch: wire.Batch{IDs: []string{"a", "b", "c"}}}
	}))
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	things := c.Database("shop").Collection("things")
	if ids, err := things.Where().IDs(ctx); err == nil {
		t.Errorf("identifiers were asked for, the server answered with three documents and no identifier, and IDs returned no error and %d identifiers", len(ids))
	}
	if docs, err := things.Where().Slice(ctx); err == nil {
		t.Errorf("documents were asked for, the server answered with three identifiers and no document, and Slice returned no error and %d documents", len(docs))
	}
}

// A connection goes back to the pool when its session is in no transaction. A commit that the
// server stops (it answers "cancelled" while the program's context lives, as a real server
// does when the commit is stopped while it waits for room) leaves the transaction open on the
// session: the driver must roll it back or close the connection, as it does when the
// program's own context ended. Otherwise the next caller writes into a transaction that
// nobody will ever commit, and is told that its document is stored.
func TestAttack10NACommitTheServerStoppedLeavesItsTransactionInThePool(t *testing.T) {
	var inAnothers atomic.Bool
	c, _ := liar10D(t, 1, honest10D, func(far net.Conn, in *wire.Reader) {
		open, stopped := false, false
		serve10N(func(req *wire.Request) wire.Response {
			switch req.Op {
			case wire.OpBegin:
				open, stopped = true, false
			case wire.OpRollback:
				open = false
			case wire.OpCommit:
				// Stopped with nothing done: the transaction is still open.
				stopped = true
				return wire.Response{Result: wire.ResultError, Error: wire.Error{Code: wire.CodeCancelled, Message: "the server stopped the request"}}
			case wire.OpPut:
				if open && stopped {
					inAnothers.Store(true)
				}
				return wire.Response{Result: wire.ResultStored, Stored: []string{"a"}}
			}
			return wire.Response{Result: wire.ResultDone}
		})(far, in)
	})
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	db := c.Database("shop")
	tx, err := db.Begin(ctx)
	if err != nil {
		t.Fatalf("the premise of this test does not hold: the transaction did not begin: %v", err)
	}
	if _, err := tx.Collection("things").Put(ctx, map[string]any{"n": 1}); err != nil {
		t.Fatalf("the premise of this test does not hold: the write inside the transaction failed: %v", err)
	}
	committed := tx.Commit(ctx)
	if committed == nil {
		t.Fatalf("the premise of this test does not hold: a commit the server stopped returned no error")
	}
	// Another caller, with nothing to do with the transaction, takes the connection of the pool.
	id, err := db.Collection("things").Put(ctx, map[string]any{"n": 2})
	if inAnothers.Load() {
		t.Errorf("the commit returned %q, and the connection went back to the pool with its transaction open: the write of another caller went into that transaction, which nobody commits, and returned the identifier %q and the error %v", committed, id, err)
	}
}

// A connection goes back to the pool with no upload open on its session. An import whose
// reader fails is abandoned, whatever the error of the reader is: a reader that is fed by an
// Export of the same client (the plain way to copy a database) fails with the error of the
// server when the export does, and the driver must not take that error for the server's word
// that the upload is over.
func TestAttack10NAnUploadWhoseReaderFailsWithAnErrorOfTheServerIsLeftOpen(t *testing.T) {
	var leftOpen atomic.Bool
	c, _ := liar10D(t, 2, honest10D, func(far net.Conn, in *wire.Reader) {
		uploading := false
		serve10N(func(req *wire.Request) wire.Response {
			switch req.Op {
			case wire.OpExport:
				return wire.Response{Result: wire.ResultError, Error: wire.Error{Code: wire.CodeNoDatabase, Message: "there is no database of that name"}}
			case wire.OpImport:
				uploading = true
			case wire.OpPart:
			case wire.OpEnd:
				uploading = false
			default:
				if uploading {
					leftOpen.Store(true)
				}
			}
			return wire.Response{Result: wire.ResultDone}
		})(far, in)
	})
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	from, into := io.Pipe()
	go func() { _ = into.CloseWithError(c.Export(ctx, "gone", into)) }()
	_, err := c.Import(ctx, "copy", from)
	if !errors.Is(err, ErrNoDatabase) {
		t.Fatalf("the premise of this test does not hold: the import whose reader failed with the error of the export returned %v", err)
	}
	// The connection used last is taken first: the next two requests use both of the pool.
	for range 2 {
		held := make(chan struct{})
		done := make(chan error, 1)
		go func() {
			done <- c.Database("shop").View(ctx, func(tx *Tx) error { <-held; return nil })
		}()
		_ = c.Ping(ctx)
		close(held)
		<-done
	}
	if leftOpen.Load() {
		t.Errorf("the import failed with %q and its connection went back to the pool with the upload still open on the session: the driver sent no end, and the next caller was given that connection", err)
	}
}

// The lock around a change of password: nobody passes beside the one who is alone, a context
// that ends takes its caller out and leaves the counts as they were, and one who gave up
// waiting to be alone holds nobody back afterwards.
func TestAttack10NTheGateUnderContextsThatEnd(t *testing.T) {
	var g gate
	var readers, writers, beside, two atomic.Int64
	stop := make(chan struct{})
	var wg sync.WaitGroup
	for i := range 8 {
		wg.Add(1)
		go func(seed int64) {
			defer wg.Done()
			r := rand.New(rand.NewSource(seed))
			for {
				select {
				case <-stop:
					return
				default:
				}
				ctx, cancel := context.WithTimeout(context.Background(), time.Duration(r.Intn(300))*time.Microsecond)
				if g.pass(ctx) == nil {
					readers.Add(1)
					if writers.Load() != 0 {
						beside.Add(1)
					}
					if r.Intn(4) == 0 {
						runtime.Gosched()
					}
					readers.Add(-1)
					g.passed()
				}
				cancel()
			}
		}(int64(i))
	}
	for i := range 3 {
		wg.Add(1)
		go func(seed int64) {
			defer wg.Done()
			r := rand.New(rand.NewSource(seed))
			for {
				select {
				case <-stop:
					return
				default:
				}
				ctx, cancel := context.WithTimeout(context.Background(), time.Duration(r.Intn(300))*time.Microsecond)
				if g.alone(ctx) == nil {
					if writers.Add(1) != 1 {
						two.Add(1)
					}
					if readers.Load() != 0 {
						beside.Add(1)
					}
					if r.Intn(4) == 0 {
						runtime.Gosched()
					}
					writers.Add(-1)
					g.left()
				}
				cancel()
			}
		}(int64(100 + i))
	}
	<-time.After(700 * time.Millisecond)
	close(stop)
	wg.Wait()
	if n := beside.Load(); n != 0 {
		t.Errorf("%d times a request passed beside the one that was let through alone", n)
	}
	if n := two.Load(); n != 0 {
		t.Errorf("%d times two requests were let through alone at once", n)
	}
	g.mu.Lock()
	if g.readers != 0 || g.waiting != 0 || g.writer {
		t.Errorf("everybody has left, and the lock counts %d who pass, %d who wait to be alone, and says somebody is alone: %v", g.readers, g.waiting, g.writer)
	}
	g.mu.Unlock()
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if err := g.alone(ctx); err != nil {
		t.Fatalf("everybody has left, and nobody is let through alone: %v", err)
	}
	g.left()

	// One passes and stays; one waits to be alone and gives up; one who came behind it must
	// then pass, while the first is still there.
	if err := g.pass(ctx); err != nil {
		t.Fatalf("nobody is alone, and a request does not pass: %v", err)
	}
	short, end := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer end()
	gaveUp := make(chan error, 1)
	go func() { gaveUp <- g.alone(short) }()
	for waits := false; !waits; {
		g.mu.Lock()
		waits = g.waiting == 1
		g.mu.Unlock()
		runtime.Gosched()
	}
	behind := make(chan error, 1)
	go func() { behind <- g.pass(ctx) }()
	if err := <-gaveUp; err == nil {
		t.Fatalf("a request was let through alone while another was passing")
	}
	if err := <-behind; err != nil {
		t.Errorf("the one who waited to be alone gave up, and the request behind it still did not pass: %v", err)
	} else {
		g.passed()
	}
	g.passed()
}

// late10N is the near end of a connection, for the test below. It ends a context at the
// moment the last byte of an answer is read, and makes the write that follows wait a moment
// before it leaves, as a write waits on a connection whose peer is slow to take it.
type late10N struct {
	net.Conn
	// left is how many bytes of the answer are still to come before end is called.
	left atomic.Int64
	end  func()
	// held says the next write waits, and cut that a time to write by that is past was set
	// on the connection while it waited.
	held, cut atomic.Bool
}

func (w *late10N) Read(b []byte) (int, error) {
	n, err := w.Conn.Read(b)
	if n > 0 && w.left.Load() > 0 && w.left.Add(-int64(n)) <= 0 {
		w.held.Store(true)
		w.end()
	}
	return n, err
}

func (w *late10N) Write(b []byte) (int, error) {
	if w.held.Load() {
		for i := 0; i < 10000 && !w.cut.Load(); i++ {
			runtime.Gosched()
		}
		w.held.Store(false)
	}
	return w.Conn.Write(b)
}

func (w *late10N) SetWriteDeadline(at time.Time) error {
	if w.held.Load() && !at.IsZero() && !at.After(time.Now()) {
		w.cut.Store(true)
	}
	return w.Conn.SetWriteDeadline(at)
}

// The frame that asks the server to stop a request is written by a goroutine of its own, which
// starts when the context of that request ends. When the context ends at the moment the answer
// arrives, the request returns with its answer, and that goroutine may run only later. It
// must then do nothing: the request it was for is answered. What it must never do is end the
// write of the request that follows, which is another one, under a context that lives.
//
// The order of events is forced here by running on one processor, where a goroutine that was
// just started runs when the one that started it next waits: on several, it is a matter of
// timing.
func TestAttack10NAnInterruptThatComesLateCutsTheNextRequest(t *testing.T) {
	defer runtime.GOMAXPROCS(runtime.GOMAXPROCS(1))
	fars := &far10D{}
	t.Cleanup(fars.hangUp)
	var near *late10N
	dial := func(context.Context) (net.Conn, error) {
		plain, far := net.Pipe()
		fars.add(far)
		w := &late10N{Conn: plain, end: func() {}}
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
					continue
				}
				var req wire.Request
				if kind != wire.KindRequest || !req.Decode(payload) {
					return
				}
				resp := wire.Response{Result: wire.ResultDone}
				switch req.Op {
				case wire.OpGet:
					// The context of this request ends when its answer has been read whole.
					resp = wire.Response{Result: wire.ResultDocument, Document: doc10N("a")}
					var frame bytes.Buffer
					if wire.Send(&frame, wire.MaxFrame, wire.KindResponse, number, resp.Append(wire.Begin(nil))) != nil {
						return
					}
					w.left.Store(int64(frame.Len()))
					if _, err := far.Write(frame.Bytes()); err != nil {
						return
					}
					continue
				case wire.OpPut:
					resp = wire.Response{Result: wire.ResultStored, Stored: []string{"b"}}
				}
				if say10D(far, number, resp) != nil {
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
	tx, err := c.Database("shop").Begin(ctx)
	if err != nil {
		t.Fatalf("the premise of this test does not hold: the transaction did not begin: %v", err)
	}
	defer tx.Rollback()
	first, end := context.WithCancel(context.Background())
	defer end()
	near.end = end
	if _, err := tx.Collection("things").Get(first, "a"); err != nil {
		t.Fatalf("the premise of this test does not hold: the request whose answer came whole returned %v", err)
	}
	// The next request of the transaction, under a context that lives for half a minute.
	_, err = tx.Collection("things").Put(ctx, map[string]any{"n": 2})
	if err != nil {
		t.Errorf("the context of the request before ended as its answer arrived, and the write of the next request was ended for it (a time to write by that is past was set on the connection: %v): the request returned %v", near.cut.Load(), err)
	}
}

// A program that leaves the loop over an answer inside its transaction has the driver tell
// the server that nobody takes the rest. A server that is honest and busy answers that with
// "in a moment" (its user asks faster than it may, and others of the same user take the turns
// first): the driver waited for it before, and the transaction went on. The transaction must
// not be lost for it now.
func TestAttack10NAnAnswerGivenUpInATransactionWhileTheServerAsksForAMoment(t *testing.T) {
	c, _ := liar10D(t, 1, honest10D, func(far net.Conn, in *wire.Reader) {
		putOff := false
		serve10N(func(req *wire.Request) wire.Response {
			switch req.Op {
			case wire.OpQuery:
				return wire.Response{Result: wire.ResultBatch, Batch: wire.Batch{Documents: []wire.Document{doc10N("a")}, Cursor: 7}}
			case wire.OpCloseCursor:
				if !putOff {
					putOff = true
					return wire.Response{Result: wire.ResultError, Error: wire.Error{Code: wire.CodeBusy, Detail: wire.DetailWait, WaitMS: 4000,
						Message: "more requests than the user may make: to be sent again in 4000 ms"}}
				}
			case wire.OpPut:
				return wire.Response{Result: wire.ResultStored, Stored: []string{"b"}}
			}
			return wire.Response{Result: wire.ResultDone}
		})(far, in)
	})
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	tx, err := c.Database("shop").Begin(ctx)
	if err != nil {
		t.Fatalf("the premise of this test does not hold: the transaction did not begin: %v", err)
	}
	defer tx.Rollback()
	things := tx.Collection("things")
	for _, err := range things.Where().All(ctx) {
		if err != nil {
			t.Fatalf("the premise of this test does not hold: the answer could not be read: %v", err)
		}
		break
	}
	if _, err := things.Put(ctx, map[string]any{"n": 2}); err != nil {
		t.Errorf("the program left the loop over an answer, the server asked for four seconds before it would hear that, and the transaction is gone: the next write in it returned %v", err)
	}
}

// A connection that died while it waited in the pool: a request that changes nothing is asked
// again on a new one, as before the mends, and a request that changes something is sent once
// and reported as one whose outcome is not known.
func TestAttack10NAConnectionThatDiedInThePool(t *testing.T) {
	var dies atomic.Bool
	var puts atomic.Int64
	c, _ := liar10D(t, 1, honest10D, func(far net.Conn, in *wire.Reader) {
		for {
			kind, number, payload, err := in.Next()
			if err != nil {
				return
			}
			var req wire.Request
			if kind != wire.KindRequest || !req.Decode(payload) {
				return
			}
			if req.Op == wire.OpPut {
				puts.Add(1)
			}
			if dies.CompareAndSwap(true, false) {
				// The request is taken, and the connection ends with no answer.
				_ = far.Close()
				return
			}
			resp := wire.Response{Result: wire.ResultDone}
			switch req.Op {
			case wire.OpCount:
				resp = wire.Response{Result: wire.ResultNumber, Number: 3}
			case wire.OpPut:
				resp = wire.Response{Result: wire.ResultStored, Stored: []string{"a"}}
			}
			if say10D(far, number, resp) != nil {
				return
			}
		}
	})
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	things := c.Database("shop").Collection("things")
	dies.Store(true)
	if n, err := things.Count(ctx); err != nil || n != 3 {
		t.Errorf("a count on a connection that died in the pool was not asked again on a new one: it returned %d and %v", n, err)
	}
	dies.Store(true)
	_, err := things.Put(ctx, map[string]any{"n": 1})
	if !errors.Is(err, syngo.ErrOutcomeUnknown) {
		t.Errorf("a write on a connection that took it and died returned %v, and not that its outcome is not known", err)
	}
	if n := puts.Load(); n != 1 {
		t.Errorf("a write on a connection that took it and died was sent %d times", n)
	}
	// The connection of the write is gone: one request puts a new one in the pool first.
	if err := c.Ping(ctx); err != nil {
		t.Fatalf("the premise of this test does not hold: a ping on a new connection returned %v", err)
	}
	dies.Store(true)
	if err := c.Ping(ctx); err != nil {
		t.Errorf("a ping on a connection that died in the pool was not asked again on a new one: %v", err)
	}
}

// An address that names a user and a password is refused, and the error that refuses it never
// repeats the password. A password with a stroke, a question mark or a hash in it (what a
// password of base64 has) ends the part of the address that names the server too early: what
// stands before that sign is then read as a port, and must not be repeated either.
func TestAttack10NAPasswordWithASlashIsRepeatedByTheError(t *testing.T) {
	noDial := Through(func(context.Context) (net.Conn, error) { return nil, errors.New("no connection is made in this test") })
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	for _, c := range []struct{ addr, secret string }{
		{"syngodbs://ann:the-secret/and-more@db.example.com:31415", "the-secret"},
		{"syngodbs://ann:the-secret?and-more@db.example.com:31415", "the-secret"},
		{"syngodbs://ann:the-secret#and-more@db.example.com:31415", "the-secret"},
		{"syngodbs://ann:31415926/and-more@db.example.com:31415", "31415926"},
	} {
		client, err := Connect(ctx, c.addr, noDial)
		if client != nil {
			_ = client.Close()
		}
		if err == nil {
			t.Errorf("an address that names a user and a password was taken")
			continue
		}
		if bytes.Contains([]byte(err.Error()), []byte(c.secret)) {
			t.Errorf("the error that refuses an address repeats the password that was in it: %v", err)
		}
	}
}

// The manual says of every answer that is not held to what was asked, identifiers that are not
// one for each document among them, that the connection is closed and never used again. A
// server that answers a write with no identifier, or two documents with five, has lied on that
// connection: the next request must not travel on it.
func TestAttack10NIdentifiersThatAreRefusedKeepTheirConnection(t *testing.T) {
	var made, pinged atomic.Int64
	c, _ := liar10D(t, 1, honest10D, func(far net.Conn, in *wire.Reader) {
		mine := made.Add(1)
		serve10N(func(req *wire.Request) wire.Response {
			switch req.Op {
			case wire.OpPut:
				return wire.Response{Result: wire.ResultStored, Stored: []string{""}}
			case wire.OpPutBatch:
				return wire.Response{Result: wire.ResultStored, Stored: []string{"a", "b", "c", "d", "e"}}
			case wire.OpPing:
				pinged.Store(mine)
			}
			return wire.Response{Result: wire.ResultDone}
		})(far, in)
	})
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	things := c.Database("shop").Collection("things")
	for name, lie := range map[string]func() error{
		"a write answered with an identifier that is empty": func() error { _, err := things.Put(ctx, map[string]any{"n": 1}); return err },
		"two documents answered with five identifiers": func() error {
			_, err := things.PutMany(ctx, []any{map[string]any{"n": 1}, map[string]any{"n": 2}})
			return err
		},
	} {
		before := made.Load()
		err := lie()
		if !errors.Is(err, ErrProtocol) {
			t.Errorf("%s returned %v, and not an error of the protocol", name, err)
			continue
		}
		if err := c.Ping(ctx); err != nil {
			t.Errorf("after %s, a ping returned %v", name, err)
			continue
		}
		if pinged.Load() <= before {
			t.Errorf("%s was refused as %q, and the next request travelled on the same connection: it was not closed", name, err)
		}
	}
}

// A connect whose context is cancelled while it waits for the welcome returns, and leaves no
// connection behind: the far end sees it closed.
func TestAttack10NAConnectThatIsCancelledClosesItsConnection(t *testing.T) {
	closed := make(chan struct{}, 4)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	time.AfterFunc(150*time.Millisecond, cancel)
	var c *Client
	err, returned := within10D(5*time.Second, func() error {
		var err error
		c, _, err = connect10D(t, ctx, 1, func(far net.Conn, in *wire.Reader) {
			// The hello is taken and nothing is said: the far end waits for the near one to go.
			_, _, _, _ = in.Next()
			closed <- struct{}{}
		})
		return err
	})
	if !returned {
		t.Fatalf("a connect whose context was cancelled has not returned five seconds later")
	}
	if err == nil || c != nil {
		t.Fatalf("a connect that was never welcomed returned a client and the error %v", err)
	}
	select {
	case <-closed:
	case <-time.After(3 * time.Second):
		t.Errorf("the connect returned %q and left its connection open", err)
	}
}
