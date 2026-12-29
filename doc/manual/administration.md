# Administration

What a program does to a server beside reading and writing documents: its databases, its
users, its backups. All of it goes through the `Client`.

```go
client, err := syngodrv.Connect(ctx, "syngodbs://db.example.com", syngodrv.Login("admin", password))
```

Most of this page is an administrator's (`syngodrv.Admin`). Where a lesser role may ask, the
page says so. A request the role does not allow returns an error that is
`syngodrv.ErrForbidden`.

The same things are done without a program, by the verbs of `syngod` and in the web pages of
the server: see the SyngoDB Server manual.

## Databases

```go
err := client.EnsureDatabase(ctx, "shop")  // made when it is not there
names, err := client.Databases(ctx)        // their names, in order
list, err := client.DatabaseList(ctx)      // with since when, and what each takes on disk
err = client.DropDatabase(ctx, "shop")     // with everything in it
```

- **A database is made on purpose**, never by being named in a request for its data. A program
  asks for the ones it uses at every start, as it declares its indexes.
- **A drop is final.** It removes the database, and what the server kept of it from earlier
  restores.
- A database name is 1 to 255 bytes of valid UTF-8, with no control character, and neither
  `.` nor `..`.
- Listing is every user's. Making and dropping are an administrator's.

All the databases of a server are one product's: a role holds for every one of them.

## Users

```go
err := client.PutUser(ctx, "reports", syngodrv.Read, password) // made, or changed
users, err := client.Users(ctx)                                 // names and roles
err = client.RemoveUser(ctx, "reports")
```

`PutUser` makes a user, or changes one that is there. A role of zero keeps the role the user
has, and an empty password the password: a new user is given both.

```go
err = client.PutUser(ctx, "reports", syngodrv.Write, "") // another role, the same password
err = client.PutUser(ctx, "reports", 0, newPassword)     // another password, the same role
```

- Names are told apart without regard to case. A name is 1 to 255 bytes of valid UTF-8, with
  no control character, and neither `.` nor `..`. A password is 1 to 72 bytes, none of them
  zero. What is none of these is refused with an error that is `syngo.ErrInvalidName`, and so
  is a new user that is given no role or no password.
- The server keeps only what checks a password, never the password. Nothing lists one.
- **Another password ends what the user has open**: the server closes every session that came
  in with the one before. A change of the role alone closes nothing, and holds from the next
  request.
- **Removing a user closes what the user has open**, at once.
- **One administrator always remains.** A change that would leave the server without one is
  refused with an error that is `syngodrv.ErrLastAdmin`. The name of no user is
  `syngodrv.ErrNoUser`.

### A user's own password

```go
err := client.SetPassword(ctx, oldPassword, newPassword)
```

Every user may change their own password, whatever their role, and gives the one they have.
The wrong one is answered as a failed login is (`syngodrv.ErrUnauthenticated`). From then on
the client logs in with the new password by itself: the program goes on. A client that came
in by a certificate has no password to change (`syngodrv.ErrForbidden`).

The server closes whatever else came in with the old password. A transaction that is open and
an answer that is still being read are on connections of the old password, and end with it.
So a program changes its password between two pieces of work, not in the middle of one.

When the connection is lost before the answer, the password may be the old one or the new
one. The client goes on with the old: a program that meets that connects again with the one
that is let in.

## Identities

An identity is a client the server knows by its certificate, in the place of a name and a
password. It has a name, a role and the fingerprint of the certificate's key.

```go
err := client.PutIdentity(ctx, "node-7", syngodrv.Write, "sha256:e958...008e")
identities, err := client.Identities(ctx)
err = client.RemoveIdentity(ctx, "node-7")
```

The certificate is made by `syngod cert client node-7`, which prints the fingerprint. A
connection that shows a certificate the deployment's authority signed, under this name and
with this fingerprint, is the identity from then on, and gives no password
([Connecting](connecting.md#who-the-program-is)).

- A role of zero keeps the role, and an empty fingerprint the fingerprint.
- **Another fingerprint is another certificate**: what the one before has open is closed. So a
  certificate that is lost is dead the moment its identity is given another, or removed.
- The fingerprint says which certificate. It is no secret, and lets nobody in.
- The last administrator is not removed (`syngodrv.ErrLastAdmin`). The name of no identity is
  `syngodrv.ErrNoIdentity`.

## Backup and restore

```go
file, _ := os.Create("shop.backup")
err := client.Backup(ctx, "shop", file)

file, _ = os.Open("shop.backup")
err = client.Restore(ctx, "shop", file)
```

**A backup** is the database as it was when the server took the request, whatever is written
to it meanwhile. It is written to any `io.Writer`, a part at a time, so its size does not
matter. Every user may ask it: a backup holds nothing a reader cannot read. The backup of a
server that is encrypted is encrypted with that server's passphrase.

At a cluster, the backup is taken at one of its nodes, and sealed by that node's passphrase.
`syngodrv.ServedBy(&name)`, given to `Backup` or to `Export`, writes in `name` the node that
served it, by its name in the list of nodes; nothing for a server. Provisional: SyngoDB Scale's
first release may still change it.

**A restore** makes the backup the database of that name, all or nothing. The backup is built
beside the databases of the server while it is sent, and is given the name in one step once it
is whole. When `Restore` fails, nothing is changed. It is an administrator's.

A database that was there under the name is replaced at that moment:

- what programs had open on it ends (`syngodrv.ErrStale`);
- the server keeps the database that was replaced for a time, for an undo: see below.

A backup made under the passphrase the server has now is restored with nothing more. One made
under another passphrase, this server's former one included, is read with the passphrase it
was made under:

```go
err = client.Restore(ctx, "shop", file, syngodrv.BackupPassphrase(theirs))
```

What is restored is then encrypted with the passphrase of the server it is restored on.

| Error | Means |
| --- | --- |
| `syngodrv.ErrBackup` | the stream is no backup, was cut short or altered, or is encrypted and the server is not. Also an export that is not whole, given to `AsNewDatabase` |
| `syngodrv.ErrPassphrase` | the passphrase of the backup is missing, or is not the right one |
| `syngodrv.ErrNoSpace` | the disk of the server has too little room left: nothing was changed |

## The undo of a restore

```go
kept, err := client.Kept(ctx)
for _, k := range kept {
    fmt.Println(k.ID, k.Name, k.At, k.Until, k.Bytes)
}
err = client.BringBack(ctx, kept[0].ID) // the database is again what it was
err = client.Discard(ctx, kept[0].ID)   // removed now, for good
```

What a restore, or an import as a new database, replaced is kept by the server: seven days,
unless its configuration says otherwise (`limits.undo`). `Kept` lists what is kept, the
oldest first, each with the database it was, when it was replaced and until when it stays.

`BringBack` undoes the replacement. What the database is at that moment is kept in its turn,
so the undo can be undone. `Discard` removes a kept database now, and has no undo. The number
of nothing that is kept is `syngodrv.ErrNoKept`.

Every kept copy stays its time, not only the last: whoever restores a wrong backup, and then
the right one, still finds the original.

## Export and import

```go
err := client.Export(ctx, "shop", file)
report, err := client.Import(ctx, "shop", file)
```

**An export** is the database as lines of JSON: for each collection the declarations of its
indexes, then its documents. It is text that other tools read, where a backup is not. Every
user may ask it.

```
{"syngo":"export","version":1,"created":"2026-11-30T15:28:33Z"}
{"collection":"users"}
{"collection":"users","index":{"name":"email","fields":["email"],"unique":true}}
{"collection":"users","doc":{"_id":"u1","name":"Ann"},"modified":"2026-11-30T15:26:44Z"}
{"syngo":"end","lines":4}
```

**An import** adds what an export holds to the database of that name: the indexes are declared
and the documents stored, each as `Put` would store it. The database must be there. Adding to
a database is a writer's.

At a cluster, a collection is made by its first document or its first index: one the export
names with neither is not made, where a server makes it empty. An import as a new database
keeps it.

The report says what was done:

```go
fmt.Println(report.Lines, report.Documents, report.Indexes, report.Refused)
```

An import stops at the first line the server refuses, with a `*syngodrv.ImportError` that names
the line. What came before stays. Two options change that:

| Option | What it does |
| --- | --- |
| `syngodrv.SkipRefusedLines()` | passes over the lines the server refuses and carries on to the end. The report counts them, and lists the first thousand. What makes the stream no export at all (a first line of another version, an end line that counts wrong) still stops it |
| `syngodrv.AsNewDatabase()` | the lines become the database, all or nothing, in the place of what was there, as a restore does. What was there is kept for an undo. Only a whole export is taken so, to its last line. It is an administrator's |

```go
report, err := client.Import(ctx, "shop", file, syngodrv.AsNewDatabase())

var bad *syngodrv.ImportError
if errors.As(err, &bad) {
    fmt.Println(bad.Line, bad.Err)
}
```

## Room on disk

```go
err := client.Compact(ctx, "shop")
bound, err := client.Measure(ctx, "shop", "attachments")
```

`Compact` has a database give back to the disk the room of what was removed or replaced.
Nothing needs it to be right: the server does the same by itself, little by little.

`Measure` sets right what the server takes for the largest document of a collection, and
returns it, in bytes. The server makes room in its memory for a document of that size before
every read of the collection, and what it takes only ever rises. A collection whose large
documents are gone is read as slowly as when it had them, until it is measured.

Both are an administrator's.

## What a database holds

```go
stats, err := db.Stats(ctx)
for _, c := range stats.Collections {
    fmt.Println(c.Name, c.Documents, len(c.Indexes))
}
fmt.Println(stats.DiskBytes)
```

`Stats` says what a database holds and how its memory is doing: the collections with their
documents and indexes, what it takes on disk, its caches, its transactions, its sorting. It is
every user's. `go doc github.com/syngodb/syngo.Stats` names every figure.
