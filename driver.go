package syngodrv

import (
	"context"
	"errors"
	"fmt"

	"github.com/syngodb/syngo"
	"github.com/syngodb/syngodrv/wire"
)

// DB is a database of a SyngoDB Server. It is safe for use by any number of goroutines, and
// shares the connections of its client with the other databases of the server.
type DB struct {
	client *Client
	name   string
	// own says the handle was made by Open, with a client that is its alone: Close closes it.
	own bool
	// willDo says what will do for the answers to what the handle reads: see Stale and Partial.
	willDo uint32
}

// Stale returns a handle on the same database whose reads say that an answer which may be a
// little old will do: a node of a cluster then answers from what it holds, without asking the
// others first, as long as that is young enough and holds everything this client wrote or was
// told of. Writes, and transactions that write, are as on the handle it came from. A Server
// always answers with what is there, which is more than was asked.
func (db *DB) Stale() *DB {
	view := *db
	view.own, view.willDo = false, db.willDo|wire.WillDoStale
	return &view
}

// Partial returns a handle on the same database whose reads say that a part of the answer will
// do where the whole cannot be given. In this release every answer is whole: the handle is
// here so that a program written today says what it can live with.
func (db *DB) Partial() *DB {
	view := *db
	view.own, view.willDo = false, db.willDo|wire.WillDoPartial
	return &view
}

// Open makes a handle on one database of a server, for a program that uses no other:
//
//	syngodbs://host:port/name
//	syngodb://host:port/name
//	syngodb+unix:///path/to/sock?database=name
//	syngodb+unix:///C:/path/to/sock?database=name   on Windows
//
// It is Connect followed by Database, in one line, and Close closes the connections. When the
// server has no database of that name it returns an error that is ErrNoDatabase: a database is
// made on purpose, with Client.EnsureDatabase.
func Open(ctx context.Context, addr string, options ...Option) (*DB, error) {
	where, err := parse(addr)
	if err != nil {
		return nil, err
	}
	if where.database == "" {
		return nil, fmt.Errorf("syngodrv: the address %q names no database; Connect makes a client of the whole server", addr)
	}
	client, err := connect(ctx, where, options)
	if err != nil {
		return nil, err
	}
	db := &DB{client: client, name: where.database, own: true}
	if _, err := db.Collections(ctx); err != nil {
		_ = client.Close()
		return nil, err
	}
	return db, nil
}

// Name is the name of the database.
func (db *DB) Name() string { return db.name }

// Collection returns a handle on the collection with that name. It never fails and sends nothing.
func (db *DB) Collection(name string) *Collection { return &Collection{db: db, name: name} }

// Collections lists the names of the collections, in order.
func (db *DB) Collections(ctx context.Context) (names []string, err error) {
	err = db.client.call(ctx, db.name, true, func(req *wire.Request) { req.Op, req.WillDo = wire.OpCollections, db.willDo }, func(resp *wire.Response) {
		names = append([]string(nil), resp.Names...)
	})
	return names, err
}

// DropCollection removes a collection with its documents and indexes.
func (db *DB) DropCollection(ctx context.Context, name string) error {
	return db.client.call(ctx, db.name, false, func(req *wire.Request) { req.Op, req.Name = wire.OpDropCollection, name }, nil)
}

// Stats says what the database holds and how its memory is doing.
func (db *DB) Stats(ctx context.Context) (stats syngo.Stats, err error) {
	err = db.client.call(ctx, db.name, true, func(req *wire.Request) { req.Op, req.WillDo = wire.OpStats, db.willDo }, func(resp *wire.Response) {
		stats = statsOf(&resp.Stats)
	})
	return stats, err
}

func statsOf(s *wire.Stats) syngo.Stats {
	out := syngo.Stats{
		DiskBytes:    s.DiskBytes,
		Cache:        syngo.CacheStats{Budget: s.Cache.Budget, Used: s.Cache.Used, Hits: s.Cache.Hits, Misses: s.Cache.Misses, Evictions: s.Cache.Evictions},
		Engine:       syngo.EngineStats{CacheBudget: s.Engine.CacheBudget, CacheUsed: s.Engine.CacheUsed, CacheHits: s.Engine.CacheHits, CacheMisses: s.Engine.CacheMisses, Buffered: s.Engine.Buffered},
		Commits:      syngo.CommitStats{Remembered: int(s.Commits.Remembered), Bytes: s.Commits.Bytes, Kept: s.Commits.Kept, KeptUsed: s.Commits.KeptUsed, KeptBudget: s.Commits.KeptBudget, Expired: s.Commits.Expired},
		Transactions: syngo.TxStats{Open: int(s.Transactions.Open), Writing: int(s.Transactions.Writing), Limit: s.Transactions.Limit, Refused: s.Transactions.Refused},
		Sorts:        syngo.SortStats{InMemory: s.Sorts.InMemory, OnDisk: s.Sorts.OnDisk, Each: s.Sorts.Each, Budget: s.Sorts.Budget, Used: s.Sorts.Used},
	}
	for _, c := range s.Collections {
		cs := syngo.CollectionStats{Name: c.Name, Documents: c.Documents}
		for _, ix := range c.Indexes {
			cs.Indexes = append(cs.Indexes, syngo.IndexStats{Name: ix.Index.Name, Fields: append([]string(nil), ix.Index.Fields...), Unique: ix.Index.Unique,
				Building: ix.Building, Rebuilding: ix.Rebuilding, Stale: ix.Stale})
		}
		out.Collections = append(out.Collections, cs)
	}
	return out
}

// Close closes the connections of a handle made by Open: every later operation then returns
// syngo.ErrClosed. A handle made by Client.Database has no connections of its own, and is
// closed with its client.
func (db *DB) Close() error {
	if db.own {
		return db.client.Close()
	}
	return nil
}

// maxAttempts is how many times in a row Update runs its function before it gives up, as the
// embedded library does.
const maxAttempts = 32

// Update runs fn in a transaction and commits what it wrote, all of it or none. When what fn
// read was changed by someone else before it could commit, fn is run again from the start: it
// may run more than once, and must have no effect outside the transaction that running it twice
// would repeat. After 32 attempts in a row Update gives up with an error that is
// syngo.ErrConflict.
//
// A function that keeps losing finishes all the same, as it does embedded: the attempt that
// runs again is told to the server as such, on the connection of the one that lost, and the
// server gives it its turn.
func (db *DB) Update(ctx context.Context, fn func(tx *Tx) error) error {
	// kept is the connection of the attempt that lost, on which the next one begins.
	var kept *conn
	defer func() {
		if kept != nil {
			db.client.give(kept)
		}
	}()
	for attempt := 1; ; attempt++ {
		tx, err := db.beginOn(ctx, kept, false, attempt > 1 && kept != nil)
		if err != nil && kept != nil && elsewhere(err, true) {
			// The node of a cluster that has the kept connection takes no transaction any more, as
			// one that stops: the attempt begins as the first did, wherever a node takes it.
			tx, err = db.beginOn(ctx, nil, false, false)
		}
		kept = nil
		if err != nil {
			return err
		}
		tx.managed, tx.keep = true, true
		err = run(tx, fn)
		if err != nil {
			tx.end(ctx, wire.OpRollback)
			if tx.again && attempt < maxAttempts && ctx.Err() == nil {
				// A node of a cluster said the transaction is over with nothing of it written,
				// and that its function may be run again: the member that kept it is the
				// group's pen no more.
				continue
			}
			return err
		}
		if err = tx.end(ctx, wire.OpCommit); !errors.Is(err, syngo.ErrConflict) {
			// Never after a commit that left and was not answered: it may have been made.
			if err != nil && tx.again && !errors.Is(err, syngo.ErrOutcomeUnknown) && attempt < maxAttempts && ctx.Err() == nil {
				continue
			}
			return err
		}
		kept, tx.lost = tx.lost, nil
		if attempt >= maxAttempts {
			return &syngo.ConflictError{Attempts: attempt}
		}
	}
}

// run runs the function of a transaction, and ends the transaction when the function panics.
func run(tx *Tx, fn func(tx *Tx) error) (err error) {
	done := false
	defer func() {
		if !done {
			tx.end(context.Background(), wire.OpRollback)
		}
	}()
	err = fn(tx)
	done = true
	return err
}

// View runs fn in a transaction that only reads: everything fn reads is the database at one
// moment. fn runs once.
func (db *DB) View(ctx context.Context, fn func(tx *Tx) error) error {
	tx, err := db.begin(ctx, true)
	if err != nil {
		return err
	}
	tx.managed = true
	err = run(tx, fn)
	tx.end(ctx, wire.OpRollback)
	return err
}

// Begin starts a transaction that the caller ends itself, with Commit or Rollback. It keeps one
// connection of the pool until then.
func (db *DB) Begin(ctx context.Context) (*Tx, error) { return db.begin(ctx, false) }

// BeginView starts a transaction that only reads and that the caller ends itself. The server is
// told it only reads when it begins, and remembers nothing to check it against.
func (db *DB) BeginView(ctx context.Context) (*Tx, error) { return db.begin(ctx, true) }

func (db *DB) begin(ctx context.Context, readOnly bool) (*Tx, error) {
	return db.beginOn(ctx, nil, readOnly, false)
}

// beginOn begins a transaction on a connection: the one given, which the attempt of an Update
// that lost had, or one of the pool. again says the transaction runs again what that attempt
// ran.
func (db *DB) beginOn(ctx context.Context, cn *conn, readOnly, again bool) (*Tx, error) {
	c := db.client
	pooled := cn == nil
	if pooled {
		// A transaction does not begin on a connection of a password that is being changed:
		// see Client.changing.
		if err := c.changing.pass(ctx); err != nil {
			return nil, err
		}
		defer c.changing.passed()
		var err error
		if cn, err = c.take(ctx); err != nil {
			return nil, err
		}
	}
	fill := func() {
		req := cn.begin(db.name)
		req.Op, req.ReadOnly, req.Again = wire.OpBegin, readOnly, again && !pooled
		if readOnly {
			req.WillDo = db.willDo
		}
	}
	fill()
	err := cn.exchange(ctx)
	if err != nil && pooled && (!cn.fresh || c.clustered()) && (unsent(err) || (died(err) && ctx.Err() == nil)) {
		// A connection that died in the pool. A transaction that began and was never heard of
		// again ends with its connection: beginning another is safe.
		if cn, err = c.again(ctx, cn); err != nil {
			return nil, err
		}
		fill()
		err = cn.exchange(ctx)
	}
	// A node of a cluster that is behind, or cut off, says so before anything began: the
	// transaction begins at another node.
	for tried := map[*place]bool{}; pooled && elsewhere(err, true); {
		tried[cn.at] = true
		if !c.more(tried) {
			break
		}
		var moved error
		if cn, moved = c.other(ctx, cn, tried); moved != nil {
			return nil, lost(err, true)
		}
		fill()
		err = cn.exchange(ctx)
	}
	if err != nil {
		c.give(cn)
		return nil, lost(err, true)
	}
	cn.held = true
	return &Tx{db: db, cn: cn, readOnly: readOnly}, nil
}

// Update runs fn in a transaction, like DB.Update, and returns the value fn returned in the
// attempt that was committed.
func Update[T any](ctx context.Context, db *DB, fn func(tx *Tx) (T, error)) (T, error) {
	var out T
	err := db.Update(ctx, func(tx *Tx) error {
		v, err := fn(tx)
		if err != nil {
			return err
		}
		out = v
		return nil
	})
	if err != nil {
		var zero T
		return zero, err
	}
	return out, nil
}

// errEndsItself is returned by Commit inside the function of Update or View.
var errEndsItself = errors.New("syngodrv: a transaction that Update or View runs is ended by what its function returns")

// Tx is a transaction: it lives on one connection, from Begin to Commit or Rollback. A Tx is for
// one goroutine at a time.
type Tx struct {
	db *DB
	// cn is the connection of the transaction, until it ends.
	cn       *conn
	readOnly bool
	// managed says Update or View runs the transaction, and ends it.
	managed bool
	// keep says the connection is not to go back to the pool when the commit loses to another:
	// it is left in lost, for the attempt that runs the function again.
	keep bool
	lost *conn
	// cursors counts the answers that are being pulled inside the transaction.
	cursors int
	// again says a node of a cluster said the transaction is over, with nothing of it
	// written, and that its function may be run again from a new Begin.
	again bool
}

// Collection returns the collection with that name, as the transaction sees it.
func (tx *Tx) Collection(name string) *Collection {
	return &Collection{db: tx.db, name: name, tx: tx}
}

// call sends a request of the transaction on its connection.
func (tx *Tx) call(ctx context.Context, fill func(req *wire.Request), read func(resp *wire.Response)) error {
	if tx.cn == nil {
		return syngo.ErrTxDone
	}
	if tx.cn.broken {
		// What the node said beside an earlier answer ended the session: nothing more is sent
		// on it.
		return tx.gone(errEnded)
	}
	fill(tx.cn.begin(tx.db.name))
	err := tx.cn.exchange(ctx)
	if err != nil {
		if tx.over() {
			return err
		}
		if tx.cn.broken {
			return tx.gone(err)
		}
		return err
	}
	if read != nil {
		read(&tx.cn.resp)
	}
	return nil
}

// over takes, of the error a node just answered a request of the transaction with, the node's word
// that the transaction is over with nothing of it written and that its function may be run
// again. The node holds the session in no transaction from there, and the Tx is over with it:
// what the function sends after this is not sent, where it would be written alone.
func (tx *Tx) over() bool {
	if tx.cn.again != wire.AgainFunction {
		return false
	}
	tx.again = true
	tx.release()
	return true
}

// errEnded says a session was ended by what its node said beside an answer.
var errEnded = errors.New("its session was ended")

// lose ends a transaction whose connection is lost before its commit was sent: the server
// ends what a session had open when the session ends, and nothing of it was written. In a
// cluster the function may run again, at another node, where the session itself was lost: not
// where the function's own context ended the request, and not where what the node sent was no
// answer.
func (tx *Tx) lose(err error) {
	lost := errors.Is(err, errUnsent) || errors.Is(err, errUnanswered) || errors.Is(err, errEnded)
	if lost && tx.db.client.clustered() && !errors.Is(err, ErrProtocol) && !errors.Is(err, context.Canceled) && !errors.Is(err, context.DeadlineExceeded) {
		tx.again = true
	}
	tx.release()
}

// gone is lose, and the error the program is given for it.
func (tx *Tx) gone(err error) error {
	tx.lose(err)
	return fmt.Errorf("%w: the transaction is lost with it: %w", ErrConnection, unwrapped(err))
}

// release gives the connection of the transaction back: the transaction is over.
func (tx *Tx) release() {
	if cn := tx.cn; cn != nil {
		tx.cn = nil
		cn.held = false
		tx.db.client.give(cn)
	}
}

// end ends the transaction with a commit or a rollback.
func (tx *Tx) end(ctx context.Context, op wire.Op) error {
	cn := tx.cn
	if cn == nil {
		if op == wire.OpCommit {
			return syngo.ErrTxDone
		}
		return nil
	}
	if cn.broken {
		// The session was ended by what the node said beside an earlier answer: nothing is
		// sent on it, neither a commit nor a rollback, and it ends with its transaction.
		if op == wire.OpCommit {
			return tx.gone(errEnded)
		}
		tx.lose(errEnded)
		return nil
	}
	cn.begin(tx.db.name).Op = op
	if op == wire.OpRollback {
		// A rollback is not to wait on a context that may be over already: it is what a program
		// does when it gives up. It has a moment of its own, and no more: a server that takes
		// it and never answers loses the connection, which rolls back as well.
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(context.WithoutCancel(ctx), settle)
		defer cancel()
	}
	err := cn.exchange(ctx)
	// A node of a cluster judges what the client was told before it serves a request, a
	// commit as well: refused there, nothing was done, and the session still stands in its
	// transaction.
	undone := false
	if op == wire.OpCommit && err != nil {
		switch cn.refused {
		case wire.CodeNotFresh, wire.CodeNoMajority:
			// The node is behind or cut off: the function may run again, at another node.
			undone, tx.again = true, true
			tx.db.client.setAside(cn.at)
		case wire.CodePositionUnknown, wire.CodePositionLost:
			undone = true
		}
		if cn.again == wire.AgainFunction {
			tx.again = true
		}
	}
	if err != nil && op == wire.OpRollback && !cn.broken {
		// A rollback that was not answered "done", for whatever reason: nobody said that
		// the transaction is over, and the connection does not go back to the pool with it.
		// The server rolls back what a session that ends had open.
		cn.close()
	}
	if err != nil && !cn.broken && (errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) || stopped(err) || undone) {
		// The program's context ended, perhaps before the request left, or the server
		// stopped or refused the commit with nothing done: the session may still be in the
		// transaction, and its connection must not go back to the pool that way. A rollback settles it; a
		// session that is in no transaction takes it as nothing.
		cn.begin(tx.db.name).Op = wire.OpRollback
		settled, cancel := context.WithTimeout(context.WithoutCancel(ctx), settle)
		if cn.exchange(settled) != nil {
			cn.close()
		}
		cancel()
	}
	if tx.keep && op == wire.OpCommit && !cn.broken && errors.Is(err, syngo.ErrConflict) {
		tx.cn, tx.lost = nil, cn
	}
	tx.release()
	switch {
	case err == nil || op == wire.OpRollback:
		return nil
	case errors.Is(err, errUnanswered):
		// The commit left and no answer came: it may have been made.
		return fmt.Errorf("%w (%w)", syngo.ErrOutcomeUnknown, unwrapped(err))
	case errors.Is(err, errUnsent):
		return fmt.Errorf("%w: the transaction is lost with it: %w", ErrConnection, unwrapped(err))
	}
	return err
}

// Commit writes what the transaction did, all of it or none, and ends the transaction. When what
// it read was changed by someone else in the meantime it returns an error that is
// syngo.ErrConflict, and nothing is written. When the connection is lost before the answer
// comes, it returns an error that is syngo.ErrOutcomeUnknown: the commit may have been made, and
// the driver does not send it again.
func (tx *Tx) Commit(ctx context.Context) error {
	if tx.managed {
		return errEndsItself
	}
	return tx.end(ctx, wire.OpCommit)
}

// Rollback ends the transaction without writing anything. On a transaction that has ended, or
// that Update or View runs, it does nothing.
func (tx *Tx) Rollback() {
	if !tx.managed {
		tx.end(context.Background(), wire.OpRollback)
	}
}
