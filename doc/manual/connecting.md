# Connecting

```go
client, err := syngodrv.Connect(ctx, "syngodbs://db.example.com", syngodrv.Login(user, password))
defer client.Close()

orders := client.Database("orders")
```

A `Client` is a server as a program sees it. Its databases are reached through it and share one
pool of connections. It is safe for any number of goroutines, and a program makes one for the
whole of its life.

## Client or database

| Call | Gives | For |
| --- | --- | --- |
| `syngodrv.Connect(ctx, address, options...)` | a `*Client` | a program that uses several databases, or makes and drops them |
| `client.Database(name)` | a `*DB` | one database of that server. It never fails, sends nothing and costs nothing |
| `syngodrv.Open(ctx, address, options...)` | a `*DB` | a program with one database: `Connect` and `Database` in one line |

`client.Database` may be called whenever a handle is needed: there is nothing to keep. A name
that is no database's shows at the first request, as an error that is
`syngodrv.ErrNoDatabase`. `Open` asks at once, and returns that error itself.

`Close` on a client, or on a handle made by `Open`, closes the connections. A handle made by
`client.Database` has none of its own and is closed with its client.

## Addresses

| Address | What it means |
| --- | --- |
| `syngodbs://host:port` | TCP with TLS, the certificate of the server checked |
| `syngodbs://host` | the same, on port 31415 |
| `syngodbs://host?insecure=true` | the same, whatever certificate the server shows |
| `syngodb://host:port` | TCP without TLS, which a server takes from its own machine only, unless its configuration says otherwise |
| `syngodbs://host1,host2:port,host3` | several nodes of a cluster, separated by commas: see [Clusters](clusters.md) |
| `syngodb+unix:///path/to/sock` | the Unix socket of a server on the same machine |
| `syngodb+unix:///C:/path/to/sock` | the same on Windows |

For `Open` the address also names the database:

```
syngodbs://host:port/name
syngodb://host:port/name
syngodb+unix:///path/to/sock?database=name
```

These are the addresses SyngoDB Server 6 took. An address written for it still says where the
server is.

An address holds no user and no password, so it can be shown and logged.

## Who the program is

A program says who it is in one of two ways.

**A user and a password:**

```go
syngodrv.Login("app", password)
```

**A certificate**, on a server that takes the certificates of clients:

```go
syngodrv.Certificate("node-7.crt", "node-7.key")
```

The two files are what `syngod cert client` makes. The server knows the client by its
certificate, as an identity with a role, and the client gives no `Login`: its certificate is
who it is. A certificate that the server does not know as an identity is refused, and is not
given a second try with a password.

What a user or an identity may do is its role, on every database of the server:

| Role | May |
| --- | --- |
| `syngodrv.Read` | read documents and ask queries; back up and export |
| `syngodrv.Write` | change documents and indexes as well; import into a database |
| `syngodrv.Admin` | everything: databases, users, identities, restores |

The role is read by the server at every request. A user whose role changes has the new one
from the next request on, with nothing to do in the program.

## Checking the server's certificate

A `syngodbs://` address checks the certificate the server shows. Which authorities it is
checked against is the program's to say:

| Option | The certificate is checked against |
| --- | --- |
| none | the authorities of the machine |
| `syngodrv.Authority("authority.crt")` | that file and no other: the certificate of the deployment's authority, as `syngod cert ensure` makes it |
| `syngodrv.TLS(rules)` | whatever the `*tls.Config` says |
| `syngodrv.CertificateNotVerified()` | nothing: any certificate is taken |

A server signs its certificates with an authority of its own deployment, which the machine
does not know. So a program is usually given the authority's certificate, one small file, and
names it with `Authority`.

`CertificateNotVerified` is what `?insecure=true` says in an address. The connection is
encrypted, and nothing says who is at the other end. It is for a server on the same machine
that signed its own certificate.

## The pool

A connection carries one request at a time. The client keeps a pool of them, and as many
requests can be under way at once as the pool has connections. One more waits for a connection
to be free.

```go
syngodrv.Connections(64)
```

The default is four for each processor, and at least 16.

Two things keep a connection for themselves until they end:

- **A transaction**, from its beginning to its commit or rollback.
- **An answer that is being read** (`for doc, err := range q.All(ctx)`), until the last of it
  has arrived or the loop is left.

A program that keeps many of either open at once needs a pool that large. A loop over an
answer that begins another query inside it uses a second connection for the time of the inner
one. Inside a transaction everything goes over the transaction's one connection.

Connections are looked after without the program. The server closes a session that says
nothing for a while (ten minutes, unless its configuration says otherwise), and the pool then
makes a new connection when one is needed. A request that changes nothing is sent again by
itself when the pooled connection it was sent on turns out to be dead. A write that may have
reached the server is never sent again: see `syngo.ErrOutcomeUnknown` in
[Errors and limits](errors_and_limits.md).

## When the server says wait

A server may answer "not now, come back in a moment": when a rate limit is set for its users,
or when a large request finds no room in the server's memory yet. The driver waits as long as
the answer says and sends the request again. Nothing was done, so nothing is done twice. A
program sees only that the call took longer.

The wait ends with the program's context. A call whose context has a deadline returns the
context's error when the deadline passes, with what the server last said. A call without a
deadline waits for as long as it takes.

A new connection is another matter: a server that has all the sessions it takes, or is busy
with logins, is asked again for half a minute at the most, and the call then returns an error
that is `syngodrv.ErrConnection`.

## Other options

| Option | What it does |
| --- | --- |
| `syngodrv.Program("billing")` | names the program to the server, for its log |
| `syngodrv.MaxMessage(bytes)` | the longest message the client takes or sends, where the server allows as much: a gibibyte unless it says otherwise. The server says its own bound when a connection is made, and the client holds itself to the smaller of the two. Never less than a megabyte: what the client sends in parts is cut for that |
| `syngodrv.Through(dial)` | has the connections made by a function, in the place of dialing the address: for a tunnel or a proxy. The address still says what is spoken over what the function returns: TLS, or not |

## Contexts

Every call that reaches the server takes a context. A request says how long its program will
wait, and the server stops working on it when that has passed. A context that is cancelled
stops the request: the call returns the context's error, and the connection goes on being
used.

**No call outlives its context by more than a few seconds, whatever the server does.** A
server that takes a request and never answers, or that takes nothing of a request while it
is being sent, loses the connection: the call returns the context's error, and what the
server did with a write is then not known (`syngo.ErrOutcomeUnknown`). What a program sends
when it gives something up (the rollback of a transaction, the giving up of an answer it
does not read to its end) has a few seconds of its own and no more, ten for a backup or a
restore that is cut; a server that answers "in a moment" meanwhile is asked again, for half
a minute at the most, so that a transaction is not lost to a rate limit. A connection is made
and welcomed within half a minute, or within the context's time where that is shorter, and
a context that is cancelled ends the wait at once.

**The connections a client opens after its first do not wait behind anybody's wrong
guesses.** A server delays the logins of an address that logins failed from, one after the
other. The answer to a login with a password carries a ticket, which the client keeps in
memory with its password and shows by itself whenever it opens another connection: the
server then knows a program that is logged in from whoever guesses passwords from the same
machine. There is nothing to set.

**What the server answers is held to what was asked.** An answer of another kind than the
request is answered with, a document with no identifier or no text, identifiers that are not
one for each document that was sent, a welcome that names limits no server names: each is an
error that is `syngodrv.ErrProtocol`, the connection is closed and never used again, and the
request is not sent a second time. A request that the server stopped for a reason of its own
(it is closing) is an error of the server, and not the program's deadline; a commit that was
stopped so is rolled back, and its transaction is over.

**An error never repeats what may be a password in an address**: an address that holds an
`@` is not repeated at all, and of one with a question mark only what stands before it.

```go
ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
defer cancel()
doc, err := users.Get(ctx, id)
```

## Is the server there

```go
err := client.Ping(ctx)
```

`Ping` asks the server whether it is there, on one connection.
