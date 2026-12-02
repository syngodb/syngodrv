# Errors and limits

## Errors

Errors are told apart with `errors.Is`, and those that say more with `errors.As`.

```go
doc, err := users.Get(ctx, id)
switch {
case errors.Is(err, syngo.ErrNotFound):
    // no such document
case errors.Is(err, syngodrv.ErrConnection):
    // the server could not be reached
case err != nil:
    return err
}
```

### The errors of the public package

They are the same embedded and through a server. An error the server reports comes back as
the very error the embedded library would have returned.

| Error | Means |
| --- | --- |
| `syngo.ErrNotFound` | there is no such document |
| `syngo.ErrExists` | `Insert`: the identifier is taken |
| `syngo.ErrDuplicate`, `*syngo.DuplicateError` | a unique index holds the value already; the error names the index and the document |
| `syngo.ErrConflict`, `*syngo.ConflictError` | others wrote what the transaction read: `Update` says so after 32 attempts, the `Commit` of a transaction made by `Begin` at the first |
| `syngo.ErrInvalidDocument`, `*syngo.DocumentError` | what was handed over is not a document; the error says why and where |
| `syngo.ErrInvalidQuery`, `*syngo.QueryError` | a query that cannot be read or asked, or a page token that is none; the error shows the place in the text |
| `syngo.ErrInvalidIndex` | an index that cannot be declared so |
| `syngo.ErrInvalidName` | a name that is not one: of a collection, a database, a user. Also a password, a role or a fingerprint that cannot be one |
| `syngo.ErrReadOnly` | a write in a transaction that only reads |
| `syngo.ErrTxDone` | a transaction used after its end |
| `syngo.ErrTxExpired` | a transaction lived too long: the server ended it because nobody used it, or because it reached its greatest age, or it stayed open for longer than the server could remember the commits made meanwhile. Nothing of it is written |
| `syngo.ErrTooLarge` | a commit that would write more than a commit may, a transaction that holds more than one may, a page asked for with more documents than a page may hold, or a request too long for one message: do it in several |
| `syngo.ErrOutcomeUnknown` | the connection was lost after a write or a commit had left, and before its answer came: it may have been made, or not |
| `syngo.ErrClosed` | the client was closed |
| `syngo.ErrFailed` | a write could not reach the disk of the server: nothing more is written to that database until the server opens it again |
| `syngo.ErrCorrupt` | the database holds something that cannot be read as what it must be: its files were damaged |

### The errors only a server has

| Error | Means |
| --- | --- |
| `syngodrv.ErrConnection` | the server could not be reached, or the connection was lost: nothing was changed |
| `syngodrv.ErrUnauthenticated` | the server refuses the login, or the user of the connection is no longer one |
| `syngodrv.ErrForbidden` | the role of the user does not allow this |
| `syngodrv.ErrNoDatabase` | the name of no database of the server |
| `syngodrv.ErrStale` | what the request stood on is no longer there: a page token of data that was replaced, an answer the server gave up, a transaction of a database that was dropped or replaced |
| `syngodrv.ErrNoUser`, `syngodrv.ErrNoIdentity` | the name of no user, of no identity |
| `syngodrv.ErrLastAdmin` | the change would leave the server without an administrator |
| `syngodrv.ErrBackup` | a stream that is not a backup the server can restore, or not an export it can make a database of |
| `syngodrv.ErrPassphrase` | the passphrase of a backup is missing, or is not the right one |
| `syngodrv.ErrNoSpace` | the disk of the server has too little room left for what was to be built |
| `syngodrv.ErrNoKept` | nothing is kept under that number |
| `syngodrv.ErrUnsupported` | the server does not know the request: it is older than the driver |
| `syngodrv.ErrProtocol` | the server and the driver do not understand each other: what answers at that address is no SyngoDB Server 7 |
| `syngodrv.ErrTooManyAnswers` | one answer too many is being read at once inside a transaction: a transaction is one session, which has so many answers open and no more (`limits.answers`). Read fewer at once, or one to its end before the next |
| `syngodrv.ErrServer` | the server failed to serve the request; its log says more |

An error that only a server reports is a `*syngodrv.ServerError`, whose `Message` is what the
server said and whose `Code` is the number the protocol gives the error. A server of a later
release may report an error this driver has no name for: it is then `ErrServer`, and its
`Code` tells it from another. An import that was refused is a `*syngodrv.ImportError`, which names the line.

A context that ends returns the context's own error (`context.DeadlineExceeded`,
`context.Canceled`).

### Which errors to try again

| Error | Try again |
| --- | --- |
| `syngo.ErrConflict` from `Commit` | yes, in a new transaction. `Update` does it by itself |
| `syngodrv.ErrConnection` | yes: nothing was changed. Inside a transaction, begin the transaction again |
| `syngo.ErrOutcomeUnknown` | not blindly. Read what is there first: the write may have been made |
| `syngodrv.ErrStale` | begin again what stood on the old data: the query from its first page, the transaction from its start |
| `syngo.ErrTxExpired`, `syngo.ErrTooLarge` | no: the same work ends the same way. Make the transaction shorter, or what is asked smaller |
| everything else | no |

A request that changes nothing (a read, a query, a count) is sent again by the driver itself
when the pooled connection it was sent on turns out to be dead. A write that may have reached
the server never is.

## Limits

What bounds a program through a server. Each is a setting of the server with a default, named
here by its key in the server's configuration. The SyngoDB Server manual says how each is set.

### Documents and names

| What | Limit |
| --- | --- |
| A document | a JSON object in valid UTF-8, nested at most 256 deep, numbers within float64 range, at most 16 MiB with its metadata (`limits.document`, 256 MiB at the very most) |
| An identifier (`_id`) | a string of 1 to 512 bytes (`syngo.MaxIDLen`) |
| The name of a database, a collection, an index, a user | 1 to 255 bytes of valid UTF-8. No database, collection or user is named `.` or `..` |
| A password | 1 to 72 bytes |
| Indexes on one collection | 64 (`limits.indexes`, 1,024 at the very most) |
| Fields in one index | 16 |

### Queries

| What | Limit |
| --- | --- |
| An answer | none: it is as long as it is |
| Documents in one page | 10,000 (`limits.page`): a page asked for with more is refused with `syngo.ErrTooLarge` |
| Conditions combined in one another (`And`, `Or`, parentheses) | 200 deep (`syngo.MaxCondDepth`). It is the depth that is bounded, not the number |
| Answers one connection has open at once | 16 (`limits.answers`); one more inside a transaction is `syngodrv.ErrTooManyAnswers` |
| An answer nobody pulls further | given up after 5 minutes (`limits.answer_idle`), then `syngodrv.ErrStale` |

### Transactions

| What | Limit |
| --- | --- |
| What one commit writes (a `PutMany`, a transaction) | 64 MiB (`limits.commit`), then `syngo.ErrTooLarge`. A commit of one document is never refused for it |
| What one transaction holds of what it read and wrote | 64 MiB (`memory.transaction`), then `syngo.ErrTooLarge` |
| What the server remembers of commits for the transactions kept open | 64 MiB (`memory.commits`), then `syngo.ErrTxExpired` for those that needed more |
| A transaction nobody uses | given up after 2 minutes (`limits.transaction_idle`), then `syngo.ErrTxExpired` |
| The longest a transaction is kept open | 1 hour (`limits.transaction_age`), then `syngo.ErrTxExpired` |
| Attempts of one `Update` | 32, then `syngo.ErrConflict` |

### Connections

| What | Limit |
| --- | --- |
| Connections a client keeps | four for each processor, 16 at least (`syngodrv.Connections`) |
| Sessions a server takes at once | 10,000 (`limits.connections`) |
| A session that says nothing | closed after 10 minutes (`limits.idle`); the pool makes a new one when needed |
| Requests a second for one user | none, unless the server sets one (`rate.requests`): a request over it waits, and is not refused |

### Memory

A program never has to count the memory of the server, and two things are worth knowing.

- **What is within the limits above is not refused because the server is short of memory at
  that moment.** A large request waits for its turn in the memory the server gives to requests
  (`memory.requests`), and is served when there is room. A program sees a call that took
  longer. The one exception is a transaction kept open that finds no room for what it holds:
  the server ends it, with `syngo.ErrTooLarge`.
- **A read asks for room by the largest document its collection ever held.** One document of
  16 MiB in a collection of small ones makes every read of that collection ask for that much
  room. Large documents are better kept in a collection of their own, and
  `client.Measure` sets the figure right once they are gone
  ([Administration](administration.md#room-on-disk)).

## Things to know

- A `Client` and a `DB` are safe for any number of goroutines. A `Tx` is for one goroutine at a
  time.
- Whatever reaches the server takes a context, and honours it.
- What the driver hands out is yours: `Document.JSON` and `Document.Meta` return copies.
- An answer being read holds the database at one moment, and one connection. Read it within
  seconds or minutes, and leave the loop when done.
- `Close` closes the connections of a client. A transaction that is open, and an answer that
  is still read, keep their connection until they end.
- Times that the server counts (when a document expires, when it was last written) are by
  the clock of the server.
