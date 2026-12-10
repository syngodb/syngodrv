package syngodrv

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/syngodb/syngo"
	"github.com/syngodb/syngodrv/wire"
)

// What the server of these tests does with a request, as its function says.
const (
	// The answer the function filled is sent.
	cover10jAnswer = iota
	// The connection is closed and nothing is sent.
	cover10jLeave
	// A frame that holds no answer is sent.
	cover10jNoise
)

// cover10jServer is a server of the tests' own, at the far end of every connection a client
// makes through it. It welcomes every hello, and answers every request as its function says:
// with "done" when the function fills nothing.
type cover10jServer struct {
	welcome wire.Welcome
	// greet, when it is set, answers the hello in the place of the welcome, and the connection
	// ends when it returns.
	greet func(far net.Conn)
	serve func(req *wire.Request, resp *wire.Response) int

	mu    sync.Mutex
	dials int
	ops   []wire.Op
	fars  []net.Conn
}

// dial is what a client is given with Through.
func (s *cover10jServer) dial(context.Context) (net.Conn, error) {
	near, far := net.Pipe()
	s.mu.Lock()
	s.dials++
	s.fars = append(s.fars, far)
	s.mu.Unlock()
	go s.run(far)
	return near, nil
}

func (s *cover10jServer) run(far net.Conn) {
	defer far.Close()
	in := wire.NewReader(far)
	if kind, _, _, err := in.Next(); err != nil || kind != wire.KindHello {
		return
	}
	if s.greet != nil {
		s.greet(far)
		return
	}
	if wire.Send(far, wire.MaxFrame, wire.KindWelcome, 0, s.welcome.Append(wire.Begin(nil))) != nil {
		return
	}
	in.Limits(wire.MaxFrame, 32<<20)
	var req wire.Request
	for {
		kind, number, payload, err := in.Next()
		if err != nil {
			return
		}
		if kind != wire.KindRequest || !req.Decode(payload) {
			continue
		}
		s.mu.Lock()
		s.ops = append(s.ops, req.Op)
		s.mu.Unlock()
		// The answer is of the kind the request is answered with, as a server's is: the driver
		// takes no other for an answer.
		resp := wire.Response{Result: wire.ResultDone}
		for r := wire.ResultDone; r <= wire.ResultDatabases; r++ {
			if req.Answers(r) {
				resp.Result = r
				break
			}
		}
		switch req.Op {
		case wire.OpPut:
			resp.Stored = []string{"a"}
		case wire.OpPutBatch:
			resp.Stored = make([]string, len(req.PutBatch.Documents))
			for i := range resp.Stored {
				resp.Stored[i] = fmt.Sprint("a", i)
			}
		}
		msg := wire.Begin(nil)
		switch s.serve(&req, &resp) {
		case cover10jLeave:
			return
		case cover10jNoise:
			// Bytes that are no message, and that say no result if they are taken for one.
			msg = append(msg, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff)
		default:
			msg = resp.Append(msg)
		}
		if wire.Send(far, wire.MaxFrame, wire.KindResponse, number, msg) != nil {
			return
		}
	}
}

// saw is how many requests of that kind the server was sent.
func (s *cover10jServer) saw(op wire.Op) (n int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, got := range s.ops {
		if got == op {
			n++
		}
	}
	return n
}

// dialed is how many connections were made to the server.
func (s *cover10jServer) dialed() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.dials
}

// cover10jClient makes a client of the server of a test.
func cover10jClient(t *testing.T, s *cover10jServer, options ...Option) *Client {
	t.Helper()
	if s.welcome.Protocol == 0 {
		s.welcome = wire.Welcome{Protocol: protocol, MaxFrame: wire.MaxFrame, MaxMessage: 32 << 20, MaxCursors: 16}
	}
	if s.serve == nil {
		s.serve = func(*wire.Request, *wire.Response) int { return cover10jAnswer }
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	c, err := Connect(ctx, "syngodb://192.0.2.1:9", append([]Option{Login("ann", "a password"), Through(s.dial)}, options...)...)
	if err != nil {
		t.Fatalf("the client of the test: %v", err)
	}
	t.Cleanup(func() {
		_ = c.Close()
		s.mu.Lock()
		defer s.mu.Unlock()
		for _, far := range s.fars {
			_ = far.Close()
		}
	})
	return c
}

// cover10jPool is how many connections wait in the pool of a client, and how many places of
// the pool are taken.
func cover10jPool(c *Client) (idle, taken int) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return len(c.places[0].idle), len(c.slots)
}

// A password that was put in an address is not repeated by the error that refuses the address.
// The rule is held for an address that can be read (TestAddresses). It must hold as well for
// one that cannot: a password with a sign that has to be escaped is the first thing a person
// gets wrong in an address, and the error is what a program logs.
func TestCover10JAnAddressThatCannotBeReadKeepsItsPassword(t *testing.T) {
	for _, text := range []string{
		"syngodbs://root:the-secret@db.example.com:port/orders",
		"syngodbs://root:the-secret%@db.example.com/orders",
		"syngodbs://root:the-secret@db example.com/orders",
		"syngodbs://root:the-secret@db.example.com/orders\x7f",
	} {
		_, err := parse(text)
		if err == nil {
			t.Errorf("an address with a user and a password was taken: %q", text)
			continue
		}
		if strings.Contains(err.Error(), "the-secret") {
			t.Errorf("the error for an address that cannot be read repeats its password: %v", err)
		}
	}
}

// A server that says it stopped a request, while the context of the program has not ended and
// has no time limit at all, does not make the driver say that the time of the program ended.
// The server answers so whenever the request ended on its side, which is also when it stops.
func TestCover10JAServerThatStopsARequestIsNotTheProgramsDeadline(t *testing.T) {
	s := &cover10jServer{serve: func(req *wire.Request, resp *wire.Response) int {
		if req.Op == wire.OpPut {
			resp.Result, resp.Error = wire.ResultError, wire.Error{Code: wire.CodeCancelled, Message: "context canceled"}
		}
		return cover10jAnswer
	}}
	c := cover10jClient(t, s)
	_, err := c.Database("shop").Collection("orders").Put(context.Background(), `{"_id":"a"}`)
	if err == nil {
		t.Fatal("a write the server stopped was reported as made")
	}
	if errors.Is(err, context.DeadlineExceeded) || errors.Is(err, context.Canceled) {
		t.Errorf("a context that has no limit and has not ended is said to have ended: %v", err)
	}
	// The answer was read whole: the connection is in step, and waits in the pool.
	if idle, taken := cover10jPool(c); idle != 1 || taken != 0 {
		t.Errorf("after the answer %d connections wait and %d places are taken", idle, taken)
	}
}

// A client keeps so many connections and no more. A request that finds them all taken waits
// for one, and no longer than its context: it then returns the error of the context, has sent
// nothing, and has taken no place that it does not give back.
func TestCover10JAFullPoolWaitsNoLongerThanTheContext(t *testing.T) {
	s := &cover10jServer{}
	c := cover10jClient(t, s, Connections(1))
	ctx := context.Background()
	tx, err := c.Database("shop").Begin(ctx)
	if err != nil {
		t.Fatalf("the transaction that takes the one connection: %v", err)
	}
	short, cancel := context.WithTimeout(ctx, 100*time.Millisecond)
	err = c.Ping(short)
	cancel()
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Errorf("a request that found no connection in its time says: %v", err)
	}
	if s.saw(wire.OpPing) != 0 || s.dialed() != 1 {
		t.Errorf("the request that had no connection was sent %d times, on %d connections", s.saw(wire.OpPing), s.dialed())
	}
	tx.Rollback()
	if err := c.Ping(ctx); err != nil {
		t.Errorf("once the connection is free again: %v", err)
	}
	if idle, taken := cover10jPool(c); idle != 1 || taken != 0 {
		t.Errorf("at the end %d connections wait and %d places are taken", idle, taken)
	}
}

// A commit whose context has ended is not sent, and its connection does not go back to the
// pool in the middle of the transaction: the transaction is rolled back first. The program is
// told that its context ended, which says that nothing was written.
func TestCover10JACommitAfterTheContextEndedRollsBack(t *testing.T) {
	s := &cover10jServer{}
	c := cover10jClient(t, s, Connections(1))
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	tx, err := c.Database("shop").Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := tx.Collection("orders").Put(ctx, `{"_id":"a"}`); err != nil {
		t.Fatalf("the write of the transaction: %v", err)
	}
	cancel()
	if err := tx.Commit(ctx); !errors.Is(err, context.Canceled) {
		t.Errorf("a commit whose context has ended says: %v", err)
	}
	if s.saw(wire.OpCommit) != 0 || s.saw(wire.OpRollback) != 1 {
		t.Errorf("the server was sent %d commits and %d rollbacks", s.saw(wire.OpCommit), s.saw(wire.OpRollback))
	}
	if idle, taken := cover10jPool(c); idle != 1 || taken != 0 {
		t.Errorf("after the commit %d connections wait and %d places are taken", idle, taken)
	}
	if err := tx.Commit(context.Background()); !errors.Is(err, syngo.ErrTxDone) {
		t.Errorf("a second commit says: %v", err)
	}
	if err := c.Ping(context.Background()); err != nil {
		t.Errorf("the connection that came back is of no use: %v", err)
	}
}

// A function of Update or View that panics leaves no transaction open and keeps no connection:
// the transaction is rolled back, the connection goes back to the pool, and the panic goes on
// to the program.
func TestCover10JAFunctionThatPanicsGivesItsConnectionBack(t *testing.T) {
	s := &cover10jServer{}
	c := cover10jClient(t, s, Connections(1))
	db := c.Database("shop")
	ctx := context.Background()
	panics := func(run func()) (recovered any) {
		defer func() { recovered = recover() }()
		run()
		return nil
	}
	if got := panics(func() { _ = db.Update(ctx, func(*Tx) error { panic("the function gave up") }) }); got != "the function gave up" {
		t.Errorf("the panic of a function of Update reached the program as %v", got)
	}
	if got := panics(func() { _ = db.View(ctx, func(*Tx) error { panic("the reader gave up") }) }); got != "the reader gave up" {
		t.Errorf("the panic of a function of View reached the program as %v", got)
	}
	if s.saw(wire.OpBegin) != 2 || s.saw(wire.OpRollback) != 2 || s.saw(wire.OpCommit) != 0 {
		t.Errorf("the server was sent %d begins, %d rollbacks and %d commits", s.saw(wire.OpBegin), s.saw(wire.OpRollback), s.saw(wire.OpCommit))
	}
	if idle, taken := cover10jPool(c); idle != 1 || taken != 0 {
		t.Errorf("after the panics %d connections wait and %d places are taken", idle, taken)
	}
}

// A transaction reads so many answers at once as the server said it allows. One more is
// refused by the driver, before it is sent: the server would end the session for it, and the
// transaction with it. The answers that are given up are closed on the server, and then there
// is room again.
func TestCover10JOneAnswerTooManyInATransactionIsRefusedBeforeItIsSent(t *testing.T) {
	var cursors uint64
	s := &cover10jServer{
		welcome: wire.Welcome{Protocol: protocol, MaxFrame: wire.MaxFrame, MaxMessage: 32 << 20, MaxCursors: 2},
		serve: func(req *wire.Request, resp *wire.Response) int {
			switch req.Op {
			case wire.OpQuery:
				// An answer that goes on.
				cursors++
				resp.Result = wire.ResultBatch
				resp.Batch = wire.Batch{Documents: []wire.Document{{ID: "a", JSON: []byte(`{"_id":"a"}`)}}, Cursor: cursors}
			case wire.OpNext:
				resp.Result = wire.ResultBatch
				resp.Batch = wire.Batch{Documents: []wire.Document{{ID: "b", JSON: []byte(`{"_id":"b"}`)}}}
			}
			return cover10jAnswer
		},
	}
	c := cover10jClient(t, s, Connections(1))
	ctx := context.Background()
	tx, err := c.Database("shop").Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	col := tx.Collection("orders")
	var refused error
	reached := false
	for _, err := range col.Where().All(ctx) {
		if err != nil {
			t.Errorf("the first answer: %v", err)
			break
		}
		for _, err := range col.Where().All(ctx) {
			if err != nil {
				t.Errorf("the second answer: %v", err)
				break
			}
			reached = true
			_, refused = col.Where().Slice(ctx)
			break
		}
		break
	}
	if !reached {
		t.Fatal("the test did not get to its third answer")
	}
	if !errors.Is(refused, ErrTooManyAnswers) {
		t.Errorf("the third answer of a transaction that may read two at once says: %v", refused)
	}
	if s.saw(wire.OpQuery) != 2 {
		t.Errorf("the server was sent %d queries, and two were to be", s.saw(wire.OpQuery))
	}
	if tx.cn == nil {
		t.Fatal("the transaction was lost with the answer that was refused")
	}
	if s.saw(wire.OpCloseCursor) != 2 || tx.cursors != 0 {
		t.Errorf("of two answers given up, %d were closed on the server, and the transaction counts %d open", s.saw(wire.OpCloseCursor), tx.cursors)
	}
	// There is room again, and an answer read to its end takes none.
	docs, err := col.Where().Slice(ctx)
	if err != nil || len(docs) != 2 || tx.cursors != 0 {
		t.Errorf("an answer after the others were given up: %d documents, %v, %d counted open", len(docs), err, tx.cursors)
	}
	tx.Rollback()
	if idle, taken := cover10jPool(c); idle != 1 || taken != 0 {
		t.Errorf("at the end %d connections wait and %d places are taken", idle, taken)
	}
}

// An answer read inside a transaction ends with it. A query the server refuses leaves the
// transaction as it was. An answer whose transaction is ended inside the loop that reads it
// says so at the next part, and asks nothing more of a connection that is no longer its own.
// A connection that dies under a query takes the transaction with it, and is not kept.
func TestCover10JAnAnswerEndsWithItsTransaction(t *testing.T) {
	const goesOn, refuses, leaves = 0, 1, 2
	var mode atomic.Int32
	s := &cover10jServer{serve: func(req *wire.Request, resp *wire.Response) int {
		if req.Op != wire.OpQuery {
			return cover10jAnswer
		}
		switch mode.Load() {
		case refuses:
			resp.Result, resp.Error = wire.ResultError, wire.Error{Code: wire.CodeInvalidQuery, Message: "this is no query"}
		case leaves:
			return cover10jLeave
		default:
			resp.Result = wire.ResultBatch
			resp.Batch = wire.Batch{Documents: []wire.Document{{ID: "a", JSON: []byte(`{"_id":"a"}`)}}, Cursor: 7}
		}
		return cover10jAnswer
	}}
	c := cover10jClient(t, s, Connections(1))
	db := c.Database("shop")
	ctx := context.Background()

	// A query the server refuses.
	tx, err := db.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	col := tx.Collection("orders")
	mode.Store(refuses)
	if _, err := col.Query("no query at all").Slice(ctx); !errors.Is(err, syngo.ErrInvalidQuery) {
		t.Errorf("a query the server refuses says: %v", err)
	}
	if tx.cn == nil || tx.cursors != 0 {
		t.Fatalf("after a query that was refused the transaction is gone (%v) or counts %d answers open", tx.cn == nil, tx.cursors)
	}

	// The transaction is committed inside the loop that reads its answer.
	mode.Store(goesOn)
	turns, last := 0, error(nil)
	for doc, err := range col.Where().All(ctx) {
		turns++
		if last = err; err != nil {
			continue
		}
		if doc == nil {
			t.Error("a turn of the loop had neither a document nor an error")
		}
		if err := tx.Commit(ctx); err != nil {
			t.Errorf("the commit inside the loop: %v", err)
		}
	}
	if turns != 2 || !errors.Is(last, syngo.ErrTxDone) {
		t.Errorf("the loop over the answer of a transaction that ended took %d turns, and the last said: %v", turns, last)
	}
	if _, err := col.Where().Slice(ctx); !errors.Is(err, syngo.ErrTxDone) {
		t.Errorf("a query in a transaction that has ended says: %v", err)
	}

	// The same, and the loop is left at once: nothing is asked about the answer either.
	tx, err = db.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	for _, err := range tx.Collection("orders").Where().All(ctx) {
		if err != nil {
			t.Errorf("the answer of the second transaction: %v", err)
		}
		tx.Rollback()
		break
	}
	if s.saw(wire.OpNext) != 0 || s.saw(wire.OpCloseCursor) != 0 {
		t.Errorf("after its transaction had ended an answer was asked for %d times and closed %d times", s.saw(wire.OpNext), s.saw(wire.OpCloseCursor))
	}
	if idle, taken := cover10jPool(c); idle != 1 || taken != 0 {
		t.Errorf("after the two transactions %d connections wait and %d places are taken", idle, taken)
	}

	// The connection dies under a query.
	tx, err = db.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	mode.Store(leaves)
	if _, err := tx.Collection("orders").Where().Slice(ctx); !errors.Is(err, ErrConnection) {
		t.Errorf("a query whose connection died says: %v", err)
	}
	if tx.cn != nil {
		t.Error("the transaction kept a connection that died")
	}
	if err := tx.Commit(ctx); !errors.Is(err, syngo.ErrTxDone) {
		t.Errorf("the commit of a transaction that was lost with its connection says: %v", err)
	}
	if idle, taken := cover10jPool(c); idle != 0 || taken != 0 {
		t.Errorf("after the connection died %d connections wait and %d places are taken", idle, taken)
	}
}

// What answers the hello and is no welcome of this protocol is refused as such, and the
// connection is closed: a welcome of another version, a welcome that allows no frame, an answer
// that is no error, a frame of another kind.
func TestCover10JAWelcomeThatIsNoneIsRefusedAndTheConnectionClosed(t *testing.T) {
	later := wire.Welcome{Protocol: protocol + 1, MaxFrame: wire.MaxFrame, MaxMessage: 1 << 20, MaxCursors: 16}
	empty := wire.Welcome{Protocol: protocol, MaxFrame: 0, MaxMessage: 1 << 20, MaxCursors: 16}
	done := wire.Response{Result: wire.ResultDone}
	ping := wire.Request{Op: wire.OpPing}
	for name, greeting := range map[string]struct {
		kind byte
		msg  []byte
	}{
		"a welcome of a later protocol":    {wire.KindWelcome, later.Append(wire.Begin(nil))},
		"a welcome that allows no frame":   {wire.KindWelcome, empty.Append(wire.Begin(nil))},
		"an answer that is no error":       {wire.KindResponse, done.Append(wire.Begin(nil))},
		"a frame that is no answer at all": {wire.KindRequest, ping.Append(wire.Begin(nil))},
	} {
		closed := make(chan bool, 1)
		s := &cover10jServer{greet: func(far net.Conn) {
			if wire.Send(far, wire.MaxFrame, greeting.kind, 0, greeting.msg) != nil {
				closed <- false
				return
			}
			// The driver closes what it was given: the end of it is read here.
			_ = far.SetReadDeadline(time.Now().Add(5 * time.Second))
			_, err := far.Read(make([]byte, 1))
			closed <- err == io.EOF
		}}
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		c, err := Connect(ctx, "syngodb://192.0.2.1:9", Login("ann", "a password"), Through(s.dial))
		cancel()
		if err == nil {
			_ = c.Close()
			t.Errorf("%s: a client was made", name)
			continue
		}
		if !errors.Is(err, ErrProtocol) {
			t.Errorf("%s: the client says: %v", name, err)
		}
		if !<-closed {
			t.Errorf("%s: the connection was left open", name)
		}
		if s.dialed() != 1 {
			t.Errorf("%s: %d connections were made", name, s.dialed())
		}
	}
}

// A request longer than the server said it takes in one message is refused by the driver as
// too large, and is not sent. The connection it was written for is as good as before.
func TestCover10JARequestLongerThanTheServerTakesIsNotSent(t *testing.T) {
	s := &cover10jServer{welcome: wire.Welcome{Protocol: protocol, MaxFrame: wire.MaxFrame, MaxMessage: 2048, MaxCursors: 16}}
	c := cover10jClient(t, s, Connections(1))
	ctx := context.Background()
	long := `{"_id":"a","text":"` + strings.Repeat("x", 4096) + `"}`
	if _, err := c.Database("shop").Collection("orders").Put(ctx, long); !errors.Is(err, syngo.ErrTooLarge) {
		t.Errorf("a request of twice what the server takes says: %v", err)
	}
	if s.saw(wire.OpPut) != 0 {
		t.Error("the request that was too long was sent")
	}
	if idle, taken := cover10jPool(c); idle != 1 || taken != 0 {
		t.Errorf("after the refusal %d connections wait and %d places are taken", idle, taken)
	}
	if _, err := c.Database("shop").Collection("orders").Put(ctx, `{"_id":"b"}`); err != nil {
		t.Errorf("a short request on the same connection: %v", err)
	}
	if s.dialed() != 1 {
		t.Errorf("%d connections were made, and the one was to do", s.dialed())
	}
}

// A server that sends something that is no answer has its connection closed, and never taken
// again. A request that changes nothing is said to have failed with the connection and with
// the protocol, and is not asked a second time: the peer is there, and what it says is not
// believed. (As the reader wrote it, the test held the second asking, which was the rule then.) A request that changes something
// is not sent twice: nobody knows whether it was done, and the error says so.
func TestCover10JWhatIsNoAnswerEndsTheConnection(t *testing.T) {
	s := &cover10jServer{serve: func(req *wire.Request, resp *wire.Response) int { return cover10jNoise }}
	c := cover10jClient(t, s)
	ctx := context.Background()
	err := c.Ping(ctx)
	if !errors.Is(err, ErrConnection) || !errors.Is(err, ErrProtocol) {
		t.Errorf("a request that changes nothing, answered by no answer, says: %v", err)
	}
	if s.saw(wire.OpPing) != 1 || s.dialed() != 1 {
		t.Errorf("it was sent %d times, on %d connections in all", s.saw(wire.OpPing), s.dialed())
	}
	if idle, taken := cover10jPool(c); idle != 0 || taken != 0 {
		t.Errorf("after it %d connections wait and %d places are taken", idle, taken)
	}
	err = c.EnsureDatabase(ctx, "shop")
	if !errors.Is(err, syngo.ErrOutcomeUnknown) {
		t.Errorf("a request that changes something, answered by no answer, says: %v", err)
	}
	if s.saw(wire.OpEnsureDatabase) != 1 {
		t.Errorf("it was sent %d times", s.saw(wire.OpEnsureDatabase))
	}
	if idle, taken := cover10jPool(c); idle != 0 || taken != 0 {
		t.Errorf("after it %d connections wait and %d places are taken", idle, taken)
	}
}

// Of two values given for one parameter of a query, the one given first travels, as embedded.
// A value that cannot be sent is refused when the text asks for its parameter, and is not
// looked at when the text asks for another whose name only begins the same.
func TestCover10JTheParametersOfAQueryAsTheyTravel(t *testing.T) {
	c := (&DB{}).Collection("users")
	m, err := c.Query("age >= :min", syngo.Args{"min": 18}, syngo.Args{"min": 99}).described(wire.AnswerDocuments)
	if err != nil {
		t.Fatalf("a parameter given twice: %v", err)
	}
	if len(m.Args) != 1 || m.Args[0].Name != "min" || len(m.Args[0].Values) != 1 || string(m.Args[0].Values[0]) != "18" {
		t.Errorf("a parameter given twice travels as %+v", m.Args)
	}
	if _, err := c.Query("(age >= :min) AND active = true", syngo.Args{"min": make(chan int)}).described(wire.AnswerDocuments); !errors.Is(err, syngo.ErrInvalidQuery) {
		t.Errorf("a value that cannot be sent, for a parameter the text asks for: %v", err)
	}
	m, err = c.Query("age >= :minimum AND age <= :min_2", syngo.Args{"min": make(chan int), "minimum": 18, "min_2": 65}).described(wire.AnswerDocuments)
	if err != nil {
		t.Fatalf("a value that cannot be sent, for a parameter the text does not ask for: %v", err)
	}
	if len(m.Args) != 2 || m.Args[0].Name != "min_2" || m.Args[1].Name != "minimum" {
		t.Errorf("the parameters the text asks for travel as %+v", m.Args)
	}
}

// A write that says its document never expires travels as that, and not as a write that says
// nothing about it: a patch keeps the time the document had unless it is told otherwise, and
// "never" is how a program takes the time away.
func TestCover10JNeverExpiresTravelsAsNever(t *testing.T) {
	for name, option := range map[string]syngo.WriteOption{
		"ExpireIn(0)":           syngo.ExpireIn(0),
		"ExpireAt of no moment": syngo.ExpireAt(time.Time{}),
	} {
		stated, err := syngo.PlainWrite([]syngo.WriteOption{option})
		if err != nil {
			t.Errorf("%s: %v", name, err)
			continue
		}
		if out := writeOf(&stated); out.Expiry != wire.ExpiryNever || out.ExpireIn != 0 || out.ExpireAt != (wire.Instant{}) {
			t.Errorf("%s travels as %+v", name, out)
		}
	}
	stated, err := syngo.PlainWrite(nil)
	if err != nil {
		t.Fatal(err)
	}
	if out := writeOf(&stated); out.Expiry == wire.ExpiryNever || out.Expiry == wire.ExpiryIn || out.Expiry == wire.ExpiryAt {
		t.Errorf("a write that says nothing of the time travels as %+v", out)
	}
}
