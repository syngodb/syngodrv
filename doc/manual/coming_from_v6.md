# Coming from version 6

SyngoDB Server 7 is a new server with a new protocol, and `syngodrv` is a new driver. A program
written for the client of version 6 is converted, not recompiled. This page says what changes
for such a program. The calls themselves are those of the embedded library of version 7, whose
own manual maps every call of version 6 to its successor ("Moving from version 6" in the
library's documentation): a program reads the same through the driver.

## What stays

- **The address.** `syngodbs://host:port`, `syngodb://host:port` and the Unix socket mean what
  they meant. An address written for version 6 still says where the server is.
- **Users and passwords.** An upgraded server keeps its users, with the passwords they had.
- **The data.** The upgrade brings every database over, document by document: see the SyngoDB
  Server manual.

## What changes

| Version 6 | Version 7 |
| --- | --- |
| A database comes into being when it is named | A database is made on purpose: `client.EnsureDatabase(ctx, name)`, at every start. One that is only named is `syngodrv.ErrNoDatabase`. Making one is an administrator's |
| The server cuts a large answer short, by its result set limits | An answer is never cut. `q.All(ctx)` reads one of any length, a batch at a time |
| Scrollers, to walk a collection past those limits | Gone: range over `collection.Where().All(ctx)`, or read page by page |
| `usingIndex`, to choose an index | Gone: the server chooses, and `Explain` says which |
| Batches and atomic operations | `PutMany`, `Modify` on a typed collection, and `db.Update` |
| A sweep of stale index entries | Gone: an index holds exactly what the documents call for, after every write and every crash |
| Queries as text in the old SyngoQL | The language is new: [SyngoQL](syngoql.md#coming-from-version-6) |
| The certificate of the server is not checked | It is checked, against the machine's authorities or `syngodrv.Authority(file)`. `?insecure=true` in the address is what version 6 did |
| A session token | None: a connection logs in once, and its role is read at every request |
| A role of `svc` | `syngodrv.Admin` |

## Errors

| A program tested for | It now tests |
| --- | --- |
| "not found" | `errors.Is(err, syngo.ErrNotFound)` |
| "already exists" | `errors.Is(err, syngo.ErrExists)` |
| a duplicate in a unique index | `errors.Is(err, syngo.ErrDuplicate)`, and `*syngo.DuplicateError` for which index |

An index declaration that the server refuses returns an error. A program that threw those
errors away under version 6 would not see a declaration that version 7 refused: look at what
`EnsureIndex` returns.

## A program, before and after

The shape of a converted program:

```go
client, err := syngodrv.Connect(ctx, address, syngodrv.Login(user, password), syngodrv.Authority(authority))
if err != nil {
    return err
}
defer client.Close()

// At every start: the databases (an administrator's to ask), then the indexes.
if err := client.EnsureDatabase(ctx, "shop"); err != nil {
    return err
}
db := client.Database("shop")
orders := db.Collection("orders")
if err := orders.EnsureIndex(ctx, syngo.Index{Name: "by_customer", Fields: []string{"customer"}}); err != nil {
    return err
}

// From here on: as an embedded database of version 7 is used.
for doc, err := range orders.Where(syngo.Eq("customer", id)).OrderBy(syngo.Desc("created")).All(ctx) {
    ...
}
```

`client.Database(name)` costs nothing and may be called wherever a handle is needed: a program
that fetched a database handle at every call goes on doing so.
