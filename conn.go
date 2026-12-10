package syngodrv

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"net"
	"sync"
	"sync/atomic"
	"time"

	"github.com/syngodb/syngo"
	"github.com/syngodb/syngodrv/wire"
)

// protocol is the version of the protocol this driver speaks, and alpn the name a TLS connection
// asks for it by.
const (
	protocol = 1
	alpn     = "syngo"
)

// cancelGrace is how long a request that was cancelled waits for the server to say so, before
// the connection is given up.
const cancelGrace = 5 * time.Second

// settle is how long the driver waits for the server on what it sends when a program gives
// something up (a rollback, an answer that is not read to its end, an upload that is cut): the
// program has left already, and is not held by a server that takes the request and is silent.
const settle = 3 * time.Second

// patient is how long the driver goes on asking a server that answers "in a moment" to what a
// program sends when it gives something up.
const patient = 30 * time.Second

// What a welcome may say and be believed. A server of this version says a megabyte for a
// frame and 256 MiB and a little for a message at the most. A peer that says a frame of a
// byte or a message of nothing is no server, and is refused. One that says a message longer
// than the client takes (mostMessage, or what MaxMessage says) is served, and the client
// holds itself to its own bound: it takes no answer longer than that, and sends no request
// longer than that, whatever the welcome allows.
const (
	leastFrame  = 1 << 10
	mostMessage = 1 << 30
	// welcomeBy is how long a connection has to be made and welcomed, whatever time the
	// program's context leaves it: a server answers a hello within seconds.
	welcomeBy = 30 * time.Second
)

// conn is one connection to the server: a session, which carries one request at a time. Whoever
// has it has it alone, from the pool until it goes back.
type conn struct {
	client *Client
	// at is the place the connection is to: the node of a cluster, or the server.
	at  *place
	nc  net.Conn
	in  *wire.Reader
	out []byte
	// req is the request being sent and resp the answer to it: both are used again for the next.
	req  wire.Request
	resp wire.Response
	// number is the number of the last request sent.
	number  uint64
	welcome wire.Welcome
	// wmu is held by whoever writes to the connection: the request, or the frame that asks the
	// server to stop it, which is written from elsewhere when the program's context ends.
	wmu sync.Mutex
	// sending says a request is being written: when the program's context ends then, the
	// write is ended, since nothing else can be written while it stands.
	sending atomic.Uint64
	// stopping counts the interrupt of the request that is under way, from the moment its
	// context is watched until the interrupt has ended or is known never to run: the request
	// waits for it before it returns, so that it never touches the next one.
	stopping sync.WaitGroup
	// pulls says what the request in req pulls when it is a "next": the next part of an
	// answer is asked the same way whatever the answer is, and the answer to it is held to
	// what was being pulled.
	pulls byte
	// most is how many documents or identifiers the answer to the request in req may hold,
	// by the limit the program gave its query, or -1.
	most int64
	// unsent is the number of the last request whose write failed, under wmu.
	unsent uint64
	// answered is the number of the last request whose answer was read, under wmu.
	answered uint64
	// own says the longest message of the connection is the client's own bound, and not what
	// the welcome said, which allowed more.
	own bool
	// broken says the connection is of no further use.
	broken bool
	// fresh says the connection was made for the request it is serving, not taken from the pool:
	// when it fails, the server is not there, and asking again would not help.
	fresh bool
	// used is when the connection went back to the pool, and waited how long it stayed there
	// before it was taken this time.
	used   time.Time
	waited time.Duration
	// small counts the requests in a row that took little memory.
	small int
	// epoch says which of the client's passwords the connection logged in with.
	epoch uint64
	// held says a transaction holds the connection: what is asked on it can be asked on no
	// other.
	held bool
	// later says the node told, on this connection, of a later list of nodes than the client
	// holds: it is asked for on this connection, which is the one that surely has it.
	later bool
	// unseen says what is sent is the client's own asking, and is not counted as the program's.
	unseen bool
	// refused is the code of the error the node answered the last exchange with, and again
	// what it said may be done again after it; both zero when the exchange brought no error
	// of the node's: an answer that never came says nothing.
	refused, again uint32
}

// keepOut is the most memory a connection holds on to for its requests once they are small
// again, and patience how many small ones in a row it takes to believe that they are.
const (
	keepOut  = 4 << 10
	patience = 32
)

// notYet is the answer of a server that has no turn for a login at this moment: it is
// checking the logins of others, or logins from the address of this program have failed
// lately, and the server makes the logins of such an address wait one after the other. It is
// no refusal of the name or of the password.
type notYet struct{ error }

func (e notYet) Unwrap() error { return e.error }

// dial makes a connection and logs in. A server that has no turn for the login yet is asked
// again, a little later each time, for as long as the caller has: a request the server puts
// off is sent again in the same way (see roundTrip), and a program that opens many
// connections at once, or shares its address with one that guesses passwords, is not failed
// for it. A name or a password that is wrong is refused at once, as before.
func (c *Client) dialAt(ctx context.Context, p *place) (*conn, error) {
	// Without a time of its own, the caller is given the moment a connection is given to
	// reach its welcome.
	if _, ok := ctx.Deadline(); !ok {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, welcomeBy)
		defer cancel()
	}
	wait := 50 * time.Millisecond
	// A node that says an entry the hello showed was lost has the client let it go and log
	// in again without it, which the welcome then gives another for.
	lostOnce := false
	for {
		cn, err := c.dialOnce(ctx, p)
		var said *ServerError
		if !lostOnce && errors.As(err, &said) && said.Code == wire.CodePositionLost {
			lostOnce = true
			continue
		}
		var later notYet
		if !errors.As(err, &later) {
			return cn, err
		}
		pause := time.NewTimer(wait)
		select {
		case <-pause.C:
		case <-ctx.Done():
			pause.Stop()
			// Still not let in when the caller's time ended: what the server said last.
			return nil, later.error
		}
		wait = min(wait*2, time.Second)
	}
}

// dialOnce makes a connection and logs in, once.
func (c *Client) dialOnce(ctx context.Context, p *place) (*conn, error) {
	var nc net.Conn
	var err error
	c.mu.Lock()
	where := p.addr
	c.mu.Unlock()
	began := time.Now()
	if c.cfg.dial != nil {
		nc, err = c.cfg.dial(ctx)
	} else {
		var d net.Dialer
		nc, err = d.DialContext(ctx, where.network, where.address)
	}
	if err != nil {
		return nil, fmt.Errorf("%w: %w", ErrConnection, err)
	}
	// Making the connection is one round trip to the node: a measure of how near it is.
	reached := time.Since(began)
	// Everything up to the welcome has the time the program's context leaves it, and no more
	// than a moment when the context sets no limit.
	limit := time.Now().Add(welcomeBy)
	if by, ok := ctx.Deadline(); ok && by.Before(limit) {
		limit = by
	}
	_ = nc.SetDeadline(limit)
	// A context that is cancelled ends the wait at once: the handshake follows the context
	// by itself, the hello and the wait for the welcome follow the connection's time.
	raw := nc
	unwatch := context.AfterFunc(ctx, func() { _ = raw.SetDeadline(time.Now()) })
	welcomed := false
	defer func() {
		if !welcomed {
			unwatch()
		}
	}()
	if c.tls != nil {
		rules := c.tls
		if !c.named && rules.ServerName != where.host {
			// The certificate is checked for the node that is dialled.
			rules = rules.Clone()
			rules.ServerName = where.host
		}
		t := tls.Client(nc, rules)
		if err := t.HandshakeContext(ctx); err != nil {
			_ = nc.Close()
			return nil, fmt.Errorf("%w: %w", ErrConnection, err)
		}
		nc = t
	}
	cn := &conn{client: c, at: p, nc: nc, in: wire.NewReader(nc), fresh: true}
	// The documents of an answer are copied before the connection reads anything else.
	cn.resp.AliasIDs = true
	user, password, has, epoch := c.login()
	cn.epoch = epoch
	hello := wire.Hello{ProtocolMin: protocol, ProtocolMax: protocol, Driver: "syngodrv " + Version, Program: c.cfg.program,
		HasPassword: has, User: user, Password: password}
	// What a cluster reads, and a Server passes over: the versions of the position's form
	// this driver reads, which is also how a node knows a driver that knows clusters; the
	// entries held for the cluster's own group; the cluster and the generation held to.
	hello.Versions, hello.Position = string([]byte{positionVersion}), string(c.pos.forHello())
	c.mu.Lock()
	if c.cl.met {
		hello.Cluster, hello.Generation = string(c.cl.id), string(c.cl.generation)
	}
	c.mu.Unlock()
	if has {
		hello.Ticket = c.shown(epoch)
	}
	cn.out = hello.Append(wire.Begin(cn.out))
	if err := wire.Send(nc, wire.LoginFrame, wire.KindHello, 0, cn.out); err != nil {
		_ = nc.Close()
		return nil, fmt.Errorf("%w: %w", ErrConnection, err)
	}
	kind, _, payload, err := cn.in.Next()
	if err != nil {
		_ = nc.Close()
		if ctxErr := ctx.Err(); ctxErr != nil {
			return nil, fmt.Errorf("%w: %w", ErrConnection, ctxErr)
		}
		return nil, fmt.Errorf("%w: %w", ErrConnection, err)
	}
	switch kind {
	case wire.KindWelcome:
		if !cn.welcome.Decode(payload) || cn.welcome.Protocol != protocol {
			_ = nc.Close()
			return nil, fmt.Errorf("%w: the welcome of the server is not one", ErrProtocol)
		}
		if w := &cn.welcome; w.MaxFrame < leastFrame || w.MaxFrame > wire.MaxFrame || w.MaxMessage < leastFrame {
			_ = nc.Close()
			return nil, fmt.Errorf("%w: the welcome of the server says a frame of %d bytes and a message of %d, which is not what a server says", ErrProtocol, w.MaxFrame, w.MaxMessage)
		}
		most := uint64(mostMessage)
		if c.cfg.message > 0 {
			most = uint64(c.cfg.message)
		}
		// Never under a frame: the parts of an upload and of a batch are the driver's own, and
		// are cut for a message of a megabyte and more.
		if most = max(most, wire.MaxFrame); cn.welcome.MaxMessage > most {
			cn.welcome.MaxMessage, cn.own = most, true
		}
	case wire.KindResponse:
		_ = nc.Close()
		if !cn.resp.Decode(payload) || cn.resp.Result != wire.ResultError {
			return nil, fmt.Errorf("%w: the server answered the hello with something else than a welcome", ErrProtocol)
		}
		if cn.resp.Error.Code == wire.CodeBusy {
			return nil, notYet{errorOf(&cn.resp.Error)}
		}
		if cn.resp.Error.Code == wire.CodePositionLost {
			c.pos.lost(cn.resp.Error.Lost.Position)
		}
		if cn.resp.Draining {
			// Beside its refusal the node says that it takes no new session.
			c.mu.Lock()
			p.leaving = true
			c.mu.Unlock()
		}
		return nil, errorOf(&cn.resp.Error)
	default:
		_ = nc.Close()
		return nil, fmt.Errorf("%w: the server answered the hello with something else than a welcome", ErrProtocol)
	}
	welcomed = true
	if !unwatch() {
		// The context ended as the welcome came: the connection may be told a time that is
		// past at any moment from here, and is not one to keep.
		_ = nc.Close()
		return nil, fmt.Errorf("%w: %w", ErrConnection, context.Cause(ctx))
	}
	_ = nc.SetDeadline(time.Time{})
	// Of a welcome of another cluster the client takes nothing: not its ticket, not its
	// bounds, not a measure of the way to it.
	if err := c.welcomed(cn); err != nil {
		_ = nc.Close()
		return nil, err
	}
	c.ticketed(cn.welcome.Ticket, epoch)
	cn.in.Limits(int(cn.welcome.MaxFrame), int(cn.welcome.MaxMessage))
	c.message.Store(cn.welcome.MaxMessage)
	c.mu.Lock()
	p.measured(reached)
	c.mu.Unlock()
	return cn, nil
}

// begin empties the request of the connection for the caller to fill.
func (cn *conn) begin(database string) *wire.Request {
	cn.req.Timeout, cn.req.Database, cn.req.Needs, cn.req.Op = 0, database, 0, 0
	cn.req.Position, cn.req.WillDo = nil, 0
	cn.pulls, cn.most = pullsNothing, -1
	return &cn.req
}

// A request fails in one of three ways, which the callers tell apart:
//
//   - the server answered with an error: the connection is as good as before;
//   - errUnsent: the connection failed before the request had left whole. The server did nothing;
//   - errUnanswered: the request left and no answer came. What the server did is not known.
var (
	errUnsent     = errors.New("the request did not leave")
	errUnanswered = errors.New("no answer came")
)

// byOldWelcome is a refusal the driver made itself, by the welcome of a connection that waited
// in the pool. Nothing was sent, and the connection is as good as before. It reads as the
// refusal it holds.
type byOldWelcome struct{ error }

func (e byOldWelcome) Unwrap() error { return e.error }

// putOffError is the error of a request that the server put off (it had no room, or its user
// asked too fast) until the program's own time ended: the error it would have been, with what
// the server last said. A program that only sees its context end would not know why.
type putOffError struct {
	error
	said string
}

func (e putOffError) Error() string {
	return e.error.Error() + " (the server put the request off: " + e.said + ")"
}

func (e putOffError) Unwrap() error { return e.error }

// unsent says the request did not reach the server, and may be tried on a new connection: the
// one it was on failed, or its welcome is too old to refuse by.
func unsent(err error) bool {
	var old byOldWelcome
	return errors.Is(err, errUnsent) || errors.As(err, &old)
}

// What a "next" pulls.
const (
	pullsNothing byte = iota
	pullsDocuments
	pullsIDs
	pullsStream
)

// sound says what is wrong with an answer of the right kind, or nothing: it holds what the
// kind of the request cannot tell. The documents of an answer are documents as far as that
// is seen at a glance (each has an identifier and a text; whether the text is JSON is not
// looked at: the server checked it when it was stored, and reading every document of every
// answer a second time is not what a driver is for). An answer holds what was asked for and
// not the other thing: documents or identifiers, a part of an answer or of a stream, no more
// than a page, an identifier for each document that was sent.
func (cn *conn) sound() string {
	req, r := &cn.req, &cn.resp
	switch r.Result {
	case wire.ResultDocument:
		if len(r.Document.ID) == 0 || len(r.Document.JSON) == 0 {
			return "the server answered with a document that has no identifier or no text"
		}
		if req.Op == wire.OpGet && r.Document.ID != req.Get.ID {
			return "the server answered with another document than the one that was asked for"
		}
	case wire.ResultNumber:
		if r.Number < 0 {
			return "the server answered with a number below nothing"
		}
	case wire.ResultBatch:
		for i := range r.Batch.Documents {
			if d := &r.Batch.Documents[i]; len(d.ID) == 0 || len(d.JSON) == 0 {
				return "the server answered with a document that has no identifier or no text"
			}
		}
		for _, id := range r.Batch.IDs {
			if id == "" {
				return "the server answered with an identifier that is empty"
			}
		}
		if req.Op == wire.OpNext && r.Batch.Cursor != 0 && r.Batch.Cursor != req.Cursor {
			return "the server answered the next part of one answer with another answer"
		}
		if n := int64(len(r.Batch.Documents) + len(r.Batch.IDs)); cn.most >= 0 && n > cn.most {
			return fmt.Sprintf("the server answered with %d documents where the program limited its answer to %d more", n, cn.most)
		}
		ids, docs, page := false, false, 0
		switch {
		case req.Op == wire.OpQuery && req.Query.Answer == wire.AnswerIDs, req.Op == wire.OpNext && cn.pulls == pullsIDs:
			ids = true
		case req.Op == wire.OpQuery && req.Query.Answer == wire.AnswerDocuments, req.Op == wire.OpNext && cn.pulls == pullsDocuments:
			docs = true
		case req.Op == wire.OpQuery && req.Query.Answer == wire.AnswerPage:
			docs, page = true, int(req.Query.PageSize)
		case req.Op == wire.OpNext:
			return "the server answered a part of an answer where a part of a stream was pulled"
		}
		switch {
		case ids && len(r.Batch.Documents) > 0:
			return "the server answered with documents where identifiers were asked for"
		case docs && len(r.Batch.IDs) > 0:
			return "the server answered with identifiers where documents were asked for"
		case page > 0 && (len(r.Batch.Documents) > page || r.Batch.Cursor != 0):
			return fmt.Sprintf("the server answered a page of %d documents with %d, or with an answer that goes on", page, len(r.Batch.Documents))
		}
	case wire.ResultStream:
		if req.Op == wire.OpNext && cn.pulls != pullsStream {
			return "the server answered a part of a stream where a part of an answer was pulled"
		}
		if req.Op == wire.OpNext && r.Stream.Cursor != 0 && r.Stream.Cursor != req.Cursor {
			return "the server answered the next part of one stream with another"
		}
	case wire.ResultStored:
		switch req.Op {
		case wire.OpPutBatch:
			if len(r.Stored) != len(req.PutBatch.Documents) {
				return fmt.Sprintf("the server answered %d documents with %d identifiers", len(req.PutBatch.Documents), len(r.Stored))
			}
			for _, id := range r.Stored {
				if id == "" {
					return "the server answered a document that was stored with no identifier"
				}
			}
		case wire.OpPut:
			// A put and an insert are answered with the identifier, which the server may
			// have chosen; a replace names its document itself, and is answered with none.
			if n := len(r.Stored); n > 1 || (req.Put.Mode != wire.WriteReplace && (n != 1 || r.Stored[0] == "")) {
				return "the server answered a document that was stored with no identifier, or with several"
			}
		}
	}
	return ""
}

// stopped says a request was stopped by the server for a reason of its own while the
// program's context lived: nothing of it was done. What it stood in (a transaction, an upload)
// may be on the server still or may have ended with it: whoever sent it settles that with one
// more request (a rollback, an abandon), which a server that has nothing open takes as
// nothing.
func stopped(err error) bool {
	var said *ServerError
	return errors.As(err, &said) && said.Code == wire.CodeCancelled
}

// died says a request left and its connection gave no answer at all: a connection that waited
// in the pool and is dead answers so, and what asked for nothing to be changed is asked again
// on a new one. An answer that came and is not one (bytes that are no answer, an answer of
// another kind than what was asked, an answer longer than the client takes) is not that: the
// peer is there, and is not asked a second time.
func died(err error) bool {
	return errors.Is(err, errUnanswered) && !errors.Is(err, ErrProtocol) && !errors.Is(err, wire.ErrTooLarge)
}

// exchange sends the request that is in req and reads its answer into resp. An error of the
// server is returned as the error it stands for; see errUnsent and errUnanswered for the others.
//
// A request that carries a secret (a password, the passphrase of a backup) is forgotten once
// it was exchanged, and so is the message it was written into: a connection waits in the pool
// for minutes, and holds nothing there that it has no use for.
func (cn *conn) exchange(ctx context.Context) error {
	err := cn.exchanged(ctx)
	if cn.req.Secret() {
		cn.req.Forget()
		clear(cn.out[:cap(cn.out)])
	}
	return err
}

// exchanged is exchange, with the request still in req afterwards.
func (cn *conn) exchanged(ctx context.Context) error {
	cn.refused, cn.again = 0, 0
	if err := ctx.Err(); err != nil {
		return err
	}
	// putOff is what the server last said when it put the request off.
	putOff := ""
	for {
		err := cn.once(ctx)
		if err != nil {
			if putOff != "" && ctx.Err() != nil {
				// The program's own time ended on a request the server had put off.
				return putOffError{err, putOff}
			}
			return err
		}
		// What a node of a cluster says beside its answer, an error as well as any other.
		cn.client.told(cn)
		if cn.resp.Result != wire.ResultError {
			if !cn.req.Answers(cn.resp.Result) {
				// An answer of another kind than what was asked: the driver does not take it
				// for the answer, and what the connection says from here on is not believed.
				cn.broken = true
				return fmt.Errorf("%w: %w: the server answered a request of kind %d with an answer of kind %d", errUnanswered, ErrProtocol, cn.req.Op, cn.resp.Result)
			}
			if wrong := cn.sound(); wrong != "" {
				cn.broken = true
				return fmt.Errorf("%w: %w: %s", errUnanswered, ErrProtocol, wrong)
			}
			return nil
		}
		e := &cn.resp.Error
		switch e.Code {
		case wire.CodeBusy:
			// The server asks for a moment: it gets it, and the request is sent again.
			putOff = e.Message
			wait := time.NewTimer(time.Duration(max(e.WaitMS, 1)) * time.Millisecond)
			select {
			case <-wait.C:
			case <-ctx.Done():
				wait.Stop()
				return putOffError{ctx.Err(), putOff}
			}
			continue
		case wire.CodeCancelled:
			if err := ctx.Err(); err != nil {
				return err
			}
			if limit, ok := ctx.Deadline(); ok && time.Until(limit) < time.Second {
				// The server stopped waiting a moment before this program's own clock did.
				return context.DeadlineExceeded
			}
			// The program's time has not ended: the server stopped the request for a reason
			// of its own (it is closing), and that is not reported as the program's deadline.
			// Whoever sent it looks at stopped: nothing of the request was done, and what it
			// stood in (a transaction, an upload) is as it was.
			return &ServerError{Message: e.Message, Code: e.Code, of: ErrServer}
		case wire.CodeProtocol:
			cn.broken = true
		}
		cn.refused, cn.again = e.Code, e.Again
		return errorOf(e)
	}
}

// once is one request and its answer.
func (cn *conn) once(ctx context.Context) error {
	if limit, ok := ctx.Deadline(); ok {
		left := time.Until(limit)
		if left <= 0 {
			return context.DeadlineExceeded
		}
		cn.req.Timeout = uint32(min(left/time.Millisecond+1, 1<<31))
	}
	// Everything the client was told of a cluster's order goes with every request.
	cn.req.Position = cn.client.pos.bytes()
	if !cn.unseen {
		cn.client.sent.Add(1)
	}
	cn.out = cn.req.Append(wire.Begin(cn.out))
	if uint64(len(cn.out)-wire.HeaderSize) > cn.welcome.MaxMessage {
		who := "the server takes"
		if cn.own {
			who = "the client holds itself to (MaxMessage)"
		}
		return fmt.Errorf("%w: the request takes %d bytes, and %s %d in one", syngo.ErrTooLarge, len(cn.out)-wire.HeaderSize, who, cn.welcome.MaxMessage)
	}
	if most := cn.welcome.MaxRequest; most != 0 && uint64(len(cn.out)-wire.HeaderSize) > most {
		// The welcome said that the user of this session sends no request so long: it is
		// refused here, with the reason, and megabytes that the server would let pass unread
		// are not sent. The server reads the role again at every request, and a user may have
		// been given another since the welcome: a connection that waited in the pool is not
		// believed, and the request is tried on a new one, whose welcome is of this moment.
		//
		// A connection that a transaction holds can be given up for no other: there the
		// request is sent, and the server, which knows the role of this moment, answers it.
		refused := fmt.Errorf("%w: the request takes %d bytes, and a user who may only read sends no request longer than %d", syngo.ErrTooLarge, len(cn.out)-wire.HeaderSize, most)
		switch {
		case cn.held:
		case !cn.fresh:
			return byOldWelcome{refused}
		default:
			return refused
		}
	}
	cn.number++
	number := cn.number
	// When the program's context ends before the answer comes, the server is asked to stop.
	var unwatch func() bool
	if ctx.Done() != nil {
		// The request is marked as being sent before its context is watched: an interrupt
		// that comes at any moment from here finds it so, until the write has ended.
		cn.sending.Store(number)
		cn.stopping.Add(1)
		unwatch = context.AfterFunc(ctx, func() {
			defer cn.stopping.Done()
			cn.interrupt(number)
		})
	}
	cn.wmu.Lock()
	err := wire.Send(cn.nc, int(cn.welcome.MaxFrame), wire.KindRequest, number, cn.out)
	if cn.sending.Store(0); err != nil {
		// Said under the lock of the writers: an interrupt that waits for it then knows that
		// the request did not leave whole, and that there is nobody to ask to stop.
		cn.unsent = number
	}
	cn.wmu.Unlock()
	// The memory of a large request is kept while large ones keep coming.
	if len(cn.out) > keepOut {
		cn.small = 0
	} else if cn.small < patience {
		cn.small++
	} else if cap(cn.out) > keepOut {
		cn.out = nil
	}
	if err != nil {
		cn.broken = true
		if unwatch != nil {
			cn.unwatched(unwatch)
		}
		if ctxErr := ctx.Err(); ctxErr != nil {
			// The program's context ended while the request was being written to a server
			// that did not take it: part of it may have left.
			return fmt.Errorf("%w: %w", errUnanswered, ctxErr)
		}
		cn.client.down(cn.at)
		return fmt.Errorf("%w: %w", errUnsent, err)
	}
	var kind byte
	var payload []byte
	for {
		var got uint64
		if kind, got, payload, err = cn.in.Next(); err != nil || kind != wire.KindResponse || got == number {
			break
		}
		// The answer to a request this connection gave up on: it is passed over.
	}
	began := false
	if unwatch != nil {
		if unwatch() {
			// It never ran, and never will.
			cn.stopping.Done()
		} else {
			began = true
		}
	}
	if began {
		// The context ended: the frame that says so is being written, or was. It is let finish,
		// so that it cannot fall into the middle of the next request.
		cn.wmu.Lock()
		cn.answered = number
		cn.wmu.Unlock()
		// And it is waited for to its end: what it does to the connection is done before
		// the next request begins, and never to that one.
		cn.stopping.Wait()
		_ = cn.nc.SetDeadline(time.Time{})
	} else {
		cn.answered = number
	}
	switch {
	case err != nil:
		cn.broken = true
		if ctxErr := ctx.Err(); ctxErr != nil {
			// The node answered nothing: not the request, and not, in the moment it was
			// given, the program's word to stop it.
			cn.client.doubt(cn.at)
			return fmt.Errorf("%w: %w", errUnanswered, ctxErr)
		}
		cn.client.down(cn.at)
		return fmt.Errorf("%w: %w", errUnanswered, err)
	case kind != wire.KindResponse || !cn.resp.Decode(payload) || cn.resp.Result == 0:
		cn.broken = true
		return fmt.Errorf("%w: %w: what the server sent is no answer", errUnanswered, ErrProtocol)
	}
	return nil
}

// interrupt asks the server to stop the request of that number, and gives it a moment to answer.
func (cn *conn) interrupt(number uint64) {
	if cn.sending.Load() == number {
		// The request itself is still being written, or is about to be, perhaps to a server
		// that does not take it: nothing can be written beside it, and the program has left.
		// The write is ended. Whether it had ended by itself a moment before is seen below.
		_ = cn.nc.SetWriteDeadline(time.Now())
	}
	cn.wmu.Lock()
	defer cn.wmu.Unlock()
	if cn.answered >= number || cn.unsent == number {
		// Answered already; or the request did not leave whole, and its connection is over:
		// there is nobody to ask to stop.
		return
	}
	// The request left whole: the server is asked to stop it, and given a moment to say so.
	_ = cn.nc.SetWriteDeadline(time.Now().Add(cancelGrace))
	_ = wire.Cancel(cn.nc, number)
	_ = cn.nc.SetReadDeadline(time.Now().Add(cancelGrace))
}

// unwatched ends the watch of a request's context, and waits for the interrupt it had begun,
// if it had: nothing of one request touches the connection once the request has returned.
func (cn *conn) unwatched(unwatch func() bool) {
	if unwatch() {
		// It never ran, and never will.
		cn.stopping.Done()
		return
	}
	cn.stopping.Wait()
}

func (cn *conn) close() {
	cn.broken = true
	_ = cn.nc.Close()
}
