# Documents

A document is a JSON object. A collection is a named set of documents, of any shapes, and exists
as soon as something is stored in it.

```go
users := db.Collection("users")
```

A handle on a collection costs nothing to make, never fails and sends nothing. It may be kept,
copied and shared between goroutines.

## The calls

| To | Call |
| --- | --- |
| store a document, replacing the one with its identifier | `Put` |
| store a new document, and fail with `ErrExists` when the identifier is taken | `Insert` |
| replace a document, and fail with `ErrNotFound` when there is none | `Replace` |
| store several documents, all or none | `PutMany` |
| change some members and leave the others | `Patch` |
| read, change in Go and write back as one step | `Modify` (typed collections) |
| read one document | `Get`, `Exists` |
| remove one document | `Delete` |
| remove every document a question finds | `Where(...).Delete` (see [Querying](querying.md)) |
| count them all, exactly | `Count` |

```go
id, err := users.Put(ctx, `{"_id":"u1","name":"Ann","age":31}`)
id, err = users.Insert(ctx, map[string]any{"name": "Bob", "age": 40}) // a new identifier
err = users.Replace(ctx, `{"_id":"u1","name":"Ann","age":32}`)
err = users.Patch(ctx, "u1", `{"age":33,"nickname":null}`) // null removes a member
doc, err := users.Get(ctx, "u1")
there, err := users.Exists(ctx, "u1")
err = users.Delete(ctx, "u1") // removing what is not there is not an error
n, err := users.Count(ctx)
```

A document is handed over as JSON text (a `string` or `[]byte`) or as any Go value, which is
encoded by its `json` tags.

`Patch` lays a JSON object over the document, as a JSON merge patch does (RFC 7386): a member
of the patch replaces the member of the document, a member that is an object is laid over the
object the document has there, and a member that is `null` removes it. A document that is not
there is `syngo.ErrNotFound`.

Through a typed collection, an answer is removed by the query under the typed one:
`typed.Where(...).Query().Delete(ctx)`.

`PutMany` stores all its documents or none. A set too large for one message travels in
several, inside one transaction, with nothing for the program to do.

## Identifiers

Every document has an identifier, the member `_id`: a string of 1 to 512 bytes. A document stored
without one is given one, which `Put` and `Insert` return. Those identifiers are 26 characters
that sort by the time they were made.

| Call | What it gives |
| --- | --- |
| `syngo.NewID()` | a new identifier, as a document stored without one is given |
| `syngo.NewIDAt(t)` | the identifier `NewID` would make at that time, for documents brought in from elsewhere |
| `syngo.IDTime(id)` | the time an identifier was made, to the millisecond |
| `syngo.IDFloor(t)` | the smallest identifier `NewID` could have made at that time |

Since identifiers sort by time, a collection whose identifiers come from `NewID` is read by
creation time as a range of identifiers, with no index:

```go
recent := events.Where(syngo.Gte("_id", syngo.IDFloor(since)))
```

## Reading a document

```go
doc, err := users.Get(ctx, "u1")
if errors.Is(err, syngo.ErrNotFound) {
    // there is none
}
doc.ID()       // "u1"
doc.JSON()     // the text, as it was stored: a copy of your own
doc.Decode(&u) // into a Go value
doc.Modified() // when it was last written
doc.Revision() // how many times it was written
doc.Expires()  // when it expires, or the zero time
doc.Meta()     // what was stored beside it, or nil
```

A `Document` never changes and may be shared between goroutines. `doc.JSON()` returns a copy,
yours to keep and to change. A program that reads many documents and wants no memory taken for
each writes them into a buffer of its own: `buf = doc.AppendJSON(buf[:0])`.

`Revision` is 1 for a new document. A document that is deleted and stored again begins again
at 1.

## Your own types

```go
type User struct {
    ID   string `json:"_id"`
    Name string `json:"name"`
    Age  int    `json:"age"`
}

users := syngodrv.Typed[User](db.Collection("users"))

u, err := users.Get(ctx, "u1")                                             // a User
err = users.Modify(ctx, "u1", func(u *User) error { u.Age++; return nil }) // read, change, write
```

The typed view has the same calls, with your type in place of documents. In the struct, the
identifier is the field tagged `json:"_id"`. Nothing about the type is stored: two views of
different types, and the untyped collection itself, can be used on one collection at the same
time.

`Modify` changes what its function changed and leaves the rest of the document exactly as it
was stored, the members your type does not declare included. So a type may be a partial view of
its documents. A typed `Put` or `Replace` is different: it stores the value it is given as the
whole document.

The function of `Modify` runs in your program, and the server holds nothing while it does. The
document is read, the function changes it, and the server takes the change only if nobody
wrote the document in between. When somebody did, the document is read again and the function
runs again. So it may run more than once, and must do nothing that running it twice would
repeat. An error it returns ends the `Modify`, and nothing is written.

## Documents that expire

```go
_, err = sessions.Put(ctx, session, syngo.ExpireIn(30*time.Minute))
_, err = sessions.Put(ctx, session, syngo.ExpireAt(midnight))
```

From the moment it expires a document is gone: for every read, every question, every count, and
for the unique values it held. The server removes it from disk shortly after.

That removal counts as a write for a transaction that is open: one that read the document, counted
its collection or looked for it loses to the removal as it would to another writer. `Update` runs
its function again by itself; a `Commit` by hand returns `syngo.ErrConflict`. It is so on a
server and in a cluster alike.

The time is counted by the clock of the server, not by the program's.

The expiry is part of each write. `Put`, `Insert` and `Replace` without the option store a
document that never expires. `Patch` and `Modify` keep what the document had; `ExpireIn(0)` makes
it permanent again.

A time past April of the year 2262 (a date in the year 9999 that stands for "never") is kept as
that last instant: the document lives until then.

## Something beside a document

```go
_, err = users.Put(ctx, user, syngo.Meta(`{"source":"import"}`))
doc.Meta() // {"source":"import"}
```

`Meta` keeps a value beside the document that is not part of it. It is returned with the
document and cannot be asked about in a question. Like the expiry, it is part of each write;
`Meta(nil)` removes it.

## What a document may be

A JSON object in valid UTF-8, nested at most 256 deep, whose numbers fit a float64, and that
weighs at most 16 MiB with what is stored beside it, unless the configuration of the server
says otherwise (`limits.document`, 256 MiB at the most). Numbers keep their exact value:
`9007199254740993` is stored and compared as written. A member name that appears twice takes
its last value.

A document that is none is refused with an error that is `syngo.ErrInvalidDocument`. The error
is a `*syngo.DocumentError`, which says what is wrong and where in the text.

## Collections

```go
names, err := db.Collections(ctx)       // the collections, in order
err = db.DropCollection(ctx, "sessions") // with its documents and its indexes
stats, err := db.Stats(ctx)             // what the database holds
```

A collection name is 1 to 255 bytes of valid UTF-8, and neither `.` nor `..`. Dropping a
collection that is not there is not an error.
