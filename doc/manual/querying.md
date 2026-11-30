# Querying

A question is built in Go, or asked as text in [SyngoQL](syngoql.md). Both make the same query.

```go
// In Go
q := users.Where(syngo.Eq("status", "active"), syngo.Gte("age", 18)).
    OrderBy(syngo.Desc("age")).Limit(20)

// As text, with named parameters
q = users.Query(`status = "active" and age >= :min order by age desc limit 20`, syngo.Args{"min": 18})
```

A query is a description. Nothing is sent to the server until the query is asked for its
answer. Each call that refines a query returns a new one and leaves the first untouched, so a
query can be kept and refined several ways.

## Reading the answer

| Call | What comes back |
| --- | --- |
| `All(ctx)` | the documents one by one, in a `for ... range` loop |
| `Slice(ctx)` | all of them, as a slice |
| `First(ctx)` | the first one, or `ErrNotFound` |
| `IDs(ctx)` | their identifiers |
| `Count(ctx)` | how many there are |
| `Page(ctx, size)` | the next `size` documents and a token for the page after |
| `Delete(ctx)` | removes them, and says how many |
| `Explain(ctx)` | how the server would answer the query: which index, where the order comes from |

```go
for doc, err := range q.All(ctx) {
    if err != nil {
        return err
    }
    fmt.Println(doc.ID())
}
```

Through a typed collection the same calls return your type. All but `Delete`, which is asked
of the query under the typed one: `typed.Where(...).Query().Delete(ctx)`.

`All` pulls the answer from the server a batch at a time, as far as the loop goes. The answer
is the database at one moment, however long the loop takes, and a loop that is left early
costs nothing more. The loop keeps one connection of the pool until the last of the answer has
arrived.

## Conditions

| Go | SyngoQL | Holds when |
| --- | --- | --- |
| `Eq`, `Ne` | `a = 1`, `a != 1` | the field equals the value, or does not |
| `Lt`, `Lte`, `Gt`, `Gte` | `a < 1`, `<=`, `>`, `>=` | the field is a value of the same kind and compares so |
| `Between` | `a between 1 and 5` | both ends included |
| `In` | `a in (1, 2, 3)` | the field equals any of them |
| `Missing`, `Exists` | `a is null`, `a is not null` | the field is missing or null, or is not |
| `Like` | `a like "sm%"` | the text matches, ignoring case (`%` any run, `_` one character) |
| `StartsWith`, `EndsWith` | `a starts with "x"`, `a ends with "x"` | the text begins or ends so, exactly |
| `Contains` | `a contains "x"` | a list has that element, or a text holds that piece |
| `Matches`, `MatchesAny` | `a matches "words"` | the text holds the words ([full text search](indexes.md#full-text-search)) |
| `And`, `Or`, `Not` | `and`, `or`, `not`, `( )` | |

`Where` joins its conditions with and. `And`, `Or` and `Not` are functions over conditions, so
the code is the tree and there is no precedence to get wrong:

```go
users.Where(syngo.Gte("age", 18), syngo.Or(syngo.Eq("role", "admin"), syngo.Eq("role", "owner")))
```

A condition is a value: building one changes no other, and one can be reused in any number of
queries. It is a description of what is asked, and the server answers it. It means the same
through a server as embedded.

The tree can be 200 deep (`syngo.MaxCondDepth`). It is the depth that is bounded, not the
number: a loop collects its conditions and combines them once, `And(conds...)`, and does not
wrap one more around the last at every turn.

`In` takes its values one by one or as one slice of any type:

```go
users.Where(syngo.In("role", "admin", "owner"))
users.Where(syngo.In("role", roles)) // roles is a []string
```

A text somebody typed goes through `syngo.QuoteLike` before it is given to `Like`, so that
their `%` is a percent sign and not "anything":

```go
users.Where(syngo.Like("name", syngo.QuoteLike(typed)))         // equal, ignoring case
users.Where(syngo.Like("name", syngo.QuoteLike(typed)+"%"))     // begins with, ignoring case
users.Where(syngo.Like("name", "%"+syngo.QuoteLike(typed)+"%")) // holds it, ignoring case
```

## The rules

Few, and no index changes any of them.

- A missing field and a null field are the same absence.
- Values of different kinds are never equal and never ordered against each other: `age > "10"`
  finds no number. Numbers compare by exact value (`1` equals `1.0`).
- A string that is an RFC 3339 timestamp (`2026-11-21T10:00:00Z`, as `time.Time` is written) is a
  time: it compares and sorts by instant, whatever its zone. A `time.Time` given to a condition
  is such a time.
- A condition on a field that holds a list holds when it holds for any element.
- Field names ignore case. Text values compare exactly; `Like` is the one comparison that
  ignores case.
- A path (`address.city`) goes through objects, and not through the elements of a list.

## Order, limit, offset

```go
q := tickets.Where(syngo.Eq("status", "open")).
    OrderBy(syngo.Desc("priority"), syngo.Asc("created")).
    Limit(50).Offset(100)
```

An answer has exactly one order: the fields of `OrderBy`, then the identifier (the larger first
when the last field is descending). With no order it comes in identifier order. So the same
question gets the same answer every time.

`Limit(n)` keeps the first n documents, and none for zero. A negative n takes the limit away.
`Offset(n)` skips n before them. There is no other limit: an answer is as long as it is, and
reading it does not load it all in memory, in the server or in the program.

`OrderBy` replaces the order the query had, the one its text stated included. With no argument
it takes the order away.

## Page by page

```go
page, err := q.Page(ctx, 50)
for err == nil {
    show(page.Items)
    if page.Next == "" {
        break
    }
    page, err = q.After(page.Next).Page(ctx, 50)
}
```

The pages, put end to end, are the answer. The token is all there is between two pages: nothing
is kept in the server, so it can go to a browser and come back an hour later. Each page is
read when it is asked for: what was written between two pages shows in the later one, where it
falls after the place the token names.

A token is signed by the server. One that was changed on the way is refused, with an error
that is `syngo.ErrInvalidQuery`. A token of a database that was since replaced (by a restore,
or by being dropped and made again) stands on data that is gone: it is answered with an error
that is `syngodrv.ErrStale`, and the program begins the answer again.

A page asked for with more documents than the server allows (10,000 unless its configuration
says otherwise, `limits.page`), or whose documents do not fit in one message, is refused with
an error that is `syngo.ErrTooLarge`: ask for smaller pages.

## Removing an answer

```go
n, err := sessions.Where(syngo.Lt("seen", cutoff)).Delete(ctx)
```

`Delete` removes the documents of the answer and returns how many. With an order and a limit it
removes the first documents of that order and no others. With no condition it empties the
collection.

- Called on a collection of the database, it works through the answer a part at a time, so an
  answer of any size goes without holding other writers back. It is not all or nothing: when
  it fails half way, what went stays gone.
- Called inside a transaction, it is part of the transaction: all or nothing, with everything
  else the transaction does.

```go
err = db.Update(ctx, func(tx *syngodrv.Tx) error {
    _, err := tx.Collection("sessions").Where(syngo.Eq("user", "ann")).Delete(ctx)
    return err
})
```

## How a query is answered

```go
plan, err := users.Where(syngo.Gte("age", 18)).Explain(ctx) // "index by_age: 1 range; exact; sorted"
```

`Explain` names the index the query goes through, says whether each document is checked against
the conditions, and where the order comes from. A query that no index serves reads the
collection and still answers right.

`Explain` is also the way to check a query at once. A text that does not read, or a condition
that cannot be one, fails when the query is asked for an answer, with an error that is
`syngo.ErrInvalidQuery`: `Explain` asks for nothing but that check.

## Queries on the command line

The server's own program asks a question without a line of Go, which helps when a query is
being written:

```
syngod query shop orders 'status = :s and total > 100 order by total desc limit 10' --arg s=open
syngod query shop orders 'status = "open"' --explain
```

It prints each document of the answer as one line of JSON. The SyngoDB Server manual has its
flags.
