# Transactions

A transaction is a set of reads and writes that happen as one, or not at all.

```go
err := db.Update(ctx, func(tx *syngodrv.Tx) error {
    accounts := syngodrv.Typed[Account](tx.Collection("accounts"))
    from, err := accounts.Get(ctx, "a")
    if err != nil {
        return err
    }
    to, err := accounts.Get(ctx, "b")
    if err != nil {
        return err
    }
    from.Balance -= 10
    to.Balance += 10
    if _, err := accounts.Put(ctx, from); err != nil {
        return err
    }
    _, err = accounts.Put(ctx, to)
    return err // nil commits; an error undoes everything
})
```

| Call | What it does |
| --- | --- |
| `db.Update(ctx, fn)` | runs `fn` and commits what it wrote, all of it or none |
| `db.View(ctx, fn)` | runs a function that only reads: everything it reads is from one moment |
| `syngodrv.Update(ctx, db, fn)` | the same as `db.Update`, and returns the value `fn` worked out |
| `db.Begin(ctx)` | a transaction ended by hand with `Commit` or `Rollback` |
| `db.BeginView(ctx)` | the same for one that only reads: it is checked against nothing |

Inside the function, `tx.Collection(name)` is an ordinary collection: `Get`, `Put`, `Where`,
`Query`, `Delete`, typed or not. What a transaction wrote, its own questions see.

```go
total, err := syngodrv.Update(ctx, db, func(tx *syngodrv.Tx) (int64, error) {
    return tx.Collection("orders").Where(syngo.Eq("status", "open")).Count(ctx)
})
```

## Three things to know

1. **Everything goes through `tx`.** What the function does to the database any other way is not
   part of the transaction.
2. **The function may run more than once.** Nothing is locked while it runs. When another
   transaction changed what it read before it could commit, it is run again from the start. So it
   must do nothing outside the database that running it twice would repeat: send the email after
   `Update` returns, not inside.
3. **Keep them short.** Read in `View`, write in a short `Update`. After 32 attempts in a row
   `Update` gives up with an error that is `syngo.ErrConflict`.

## What they promise

Transactions are strictly serializable: the result is as if they had run one at a time, in the
order they committed, questions included. A transaction that fails leaves no trace.

A transaction sees the database as it was when it began, plus its own writes. Nothing it writes
is seen by anyone else until it commits, and then all of it is seen at once.

A single call (`Put`, `Patch`, `Modify`, `PutMany`) is a transaction by itself and needs no
`Update` around it.

## Through a server

A transaction lives on one connection of the pool, from its beginning to its end, and is all
in one database. Four things follow, which an embedded database does not have:

- **A transaction is for one goroutine at a time.** Goroutines that use it in turns, never
  together, use it as one would.
- **The server gives up a transaction nobody uses.** One that sends nothing for two minutes is
  ended, and none is kept open for more than an hour, unless the configuration of the server
  says otherwise (`limits.transaction_idle`, `limits.transaction_age`). What is then done with
  it, its commit included, returns an error that is `syngo.ErrTxExpired`, and nothing of it is
  written.
- **A commit whose answer never came is not known.** When the connection is lost after the
  commit has left, `Commit` and `Update` return an error that is `syngo.ErrOutcomeUnknown`:
  the commit may have been made, or not. The driver never sends it again by itself, since
  doing it twice is not doing it once. It is for the program to read what is there and decide.
- **A database that is replaced ends what stood on it.** A transaction of a database that was
  dropped, or replaced by a restore, ends with an error that is `syngodrv.ErrStale`.

## Ended by hand

```go
tx, err := db.Begin(ctx)
if err != nil {
    return err
}
defer tx.Rollback() // does nothing once the transaction has committed
...
err = tx.Commit(ctx) // an error that is ErrConflict: begin again
```

`Begin` is for work that cannot be put in one function. There the conflict is the caller's to
handle. `Commit` ends the transaction whatever it returns: after an error other than
`syngo.ErrOutcomeUnknown`, nothing was written, and the work begins again in a new
transaction. Every transaction that is begun must be ended. Everything else should use
`Update`.

A transaction that wrote something is checked against every commit made since it began, and
the server remembers those commits within a bound (`memory.commits`, 64 MiB). One that stays
open past that goes on reading, and its next write and its commit are refused with
`syngo.ErrTxExpired`. It is not a conflict: the transaction lived too long. A transaction that
will only read is begun with `BeginView` and costs none of this.

One transaction holds 64 MiB at most of what it read and wrote (`memory.transaction`), then
`syngo.ErrTooLarge`. And what one commit writes is bounded too (`limits.commit`, 64 MiB): a
larger one is refused with `syngo.ErrTooLarge`, and is written in several.

## What is not in a transaction

Indexes are declared, rebuilt and dropped through the collection of the database. Dropping a
collection, backups, restores and imports are not part of a transaction either.
