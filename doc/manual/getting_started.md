# Getting started

The driver gives a Go program a database that lives behind SyngoDB Server. This page goes from
nothing to a program that stores, reads and asks. It takes a server that runs: the SyngoDB
Server manual says how to make one.

## Add it to a program

```go
import (
    "github.com/syngodb/syngo"    // conditions, documents, errors
    "github.com/syngodb/syngodrv" // the driver
)
```

`syngodrv` connects. `syngo` holds what a program writes with (`syngo.Eq`, `syngo.Index`,
`syngo.ErrNotFound`). It is the package a program that embeds its database uses too, so the
same code reads the same either way.

A program takes the driver by its version, and `syngo` comes with it:

```
go get github.com/syngodb/syngodrv@v0.1.0
```

The driver is at v0, so a later version may still change what a program calls. `syngo` is at
v1: what a program writes with it stays as it is.

## Connect

```go
ctx := context.Background()

client, err := syngodrv.Connect(ctx, "syngodbs://db.example.com:31415",
    syngodrv.Login("app", password),
    syngodrv.Authority("authority.crt"))
if err != nil {
    return err
}
defer client.Close()
```

The address says where the server is and how it is reached: `syngodbs://` is TCP with TLS.
The user and the password are an option, never a part of the address. `Authority` names the
certificate of the deployment's authority, which the server's own certificate is checked
against. [Connecting](connecting.md) has every address and every option.

A wrong address and a wrong login are known here, at `Connect`, and not at the first request.

## Make a database

```go
if err := client.EnsureDatabase(ctx, "shop"); err != nil {
    return err
}
db := client.Database("shop")
```

A database is made on purpose, never by being named. `EnsureDatabase` makes it when it is not
there and changes nothing when it is, so a program calls it at every start. It is an
administrator's to ask: a program that runs with a lesser role is given its databases by
whoever installs it.

A program that uses one database, which is there already, opens it in one line:

```go
db, err := syngodrv.Open(ctx, "syngodbs://db.example.com:31415/shop",
    syngodrv.Login("app", password),
    syngodrv.Authority("authority.crt"))
defer db.Close()
```

## Store and read

Any JSON object is a document. A collection exists as soon as something is stored in it.

```go
events := db.Collection("events")

id, err := events.Put(ctx, `{"kind":"login","user":"ann","at":"2026-11-21T10:00:00Z"}`)
doc, err := events.Get(ctx, id)
fmt.Println(doc.ID(), string(doc.JSON()))
```

The document came without an identifier (the member `_id`), so it was given one, and `Put`
returned it.

## Use your own types

```go
type User struct {
    ID    string `json:"_id"`
    Name  string `json:"name"`
    Email string `json:"email"`
    Age   int    `json:"age"`
}

users := syngodrv.Typed[User](db.Collection("users"))

id, err := users.Put(ctx, User{Name: "Ann", Email: "ann@example.com", Age: 31})
ann, err := users.Get(ctx, id) // a User
```

The `json` tags are the only mapping there is.

## Ask a question

As text, in [SyngoQL](syngoql.md):

```go
q := users.Query(`age >= :min and name like "a%" order by age desc limit 20`, syngo.Args{"min": 18})
for u, err := range q.All(ctx) {
    if err != nil {
        return err
    }
    fmt.Println(u.Name)
}
```

Or in Go. It is the same question and gets the same answer:

```go
adults, err := users.Where(syngo.Gte("age", 18), syngo.Like("name", "a%")).
    OrderBy(syngo.Desc("age")).Limit(20).Slice(ctx)
```

## Make it fast

```go
err = users.EnsureIndex(ctx, syngo.Index{Name: "by_age", Fields: []string{"age"}})
```

An index makes a question fast. It never changes the answer.

## Change several documents as one

```go
err = db.Update(ctx, func(tx *syngodrv.Tx) error {
    users := syngodrv.Typed[User](tx.Collection("users"))
    ann, err := users.Get(ctx, id)
    if err != nil {
        return err
    }
    ann.Age++
    _, err = users.Put(ctx, ann)
    return err // nil commits; an error undoes everything
})
```

## Tell errors apart

```go
_, err = users.Get(ctx, "nobody")
if errors.Is(err, syngo.ErrNotFound) {
    // there is no such document
}
```

An error met through a server is the error met embedded. What only a server can say (no
connection, a login refused, a role that does not allow) is an error of the driver:
[Errors and limits](errors_and_limits.md).

## Where next

- [Connecting](connecting.md): addresses, certificates, the pool.
- [Documents](documents.md): every way to store, change and remove.
- [Querying](querying.md) and [SyngoQL](syngoql.md): everything a question can say.
- [Indexes and full text search](indexes.md), [Transactions](transactions.md).
- [Administration](administration.md): databases, users, backup and restore.
