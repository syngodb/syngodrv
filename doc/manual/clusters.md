# Clusters

```go
client, err := syngodrv.Connect(ctx, "syngodbs://node1.example.com", syngodrv.Login(user, password),
    syngodrv.Authority("cluster-authority.pem"))
```

A cluster of SyngoDB Scale is several machines that hold the same databases. It speaks the
protocol of SyngoDB Server, so a program written for a server runs against a cluster with its
address changed and nothing else: the same calls, the same errors, the same transactions.

SyngoDB Scale is in preview. What this page says holds for the preview, and the list at its end
says what the preview does not do yet.

## One address is enough

A program names one node, or several:

| Address | What it means |
| --- | --- |
| `syngodbs://node1.example.com` | one node of the cluster, on port 31415 |
| `syngodbs://node1.example.com,node2.example.com:31416,node3.example.com/orders` | three nodes, separated by commas, each with its own port or 31415; for `Open`, the database |
| `syngodbs://node1.example.com?strict=true` | only the nodes the address names: see "Holding to the nodes you name" |

The node that answers tells the driver of every other node, and the driver takes it from
there. A program never chooses a node and never needs to know how many there are.

Why name several, then: the one node an address names may be the one that is down when the
program starts. With two or three named, the driver starts as long as one of them answers. With
several named, the driver also asks two of them before it serves anything, and refuses to
start when they turn out to be of two different clusters.

Several addresses are for a cluster. A server has one: an address that names several and
leads to a server is refused, since nothing tells two servers apart and a program would read
at one what it wrote at the other.

## What the driver does by itself

| It | So that |
| --- | --- |
| keeps the list of the cluster's nodes, and learns of every change: from the answers while the program works, and by asking by itself while the program is silent | a node added tomorrow is used tomorrow, with no change to the program |
| measures how far each node is, and asks the nearest; nodes of its own site before any other, where the cluster's operator stated site addresses | a program in one hall is not served from another |
| goes to another node when its node is stopped, is being drained for maintenance, falls behind or is cut off from the others | the program sees no error while any node can serve it |
| gives no node all of a request's time while another that serves is left to ask, and leaves a node that answers nothing until it answers again | a machine that lost its power, or a firewall that drops, costs the requests that were under way at it their time, the next one half of its time, and nothing after that |
| never gives up an address the program gave it, and sets aside, without an error, a node it learned of and cannot reach | a node behind a firewall the program cannot pass costs nothing |
| carries with every request what the cluster told it of the program's own writes | whichever node answers next has what the program wrote: it reads its own writes, everywhere |
| holds to the cluster it first met | an address that leads somewhere else is an error, not a silent change of data |

None of this takes a call or an option.

## Reads that may be a little old

By default every read is fresh: the node that answers first makes sure nothing newer exists
anywhere in the cluster. That costs one exchange between two nodes. A program that can live
with an answer that may be a little old says so, on a handle of its own:

```go
orders := client.Database("orders")
recent := orders.Stale()

doc, err := recent.Collection("items").Get(ctx, id)   // may be a little old
doc, err = orders.Collection("items").Get(ctx, id)    // fresh, as always
```

| Handle | Its reads |
| --- | --- |
| `db` | are fresh |
| `db.Stale()` | are answered by the node at once, from what it holds, as long as that is young enough. They still hold everything this program wrote itself: the driver sees to that |
| `db.Partial()` | say that a part of the answer will do where the whole cannot be given. In the preview every answer is whole |

The handles cost nothing and send nothing: make them where they are needed. Writes, and
transactions that write, are the same through any of them. A server always answers fresh and
whole, which is more than was asked.

## Holding to the nodes you name

```go
syngodrv.Connect(ctx, "syngodbs://node1.example.com,node2.example.com", syngodrv.Login(user, password),
    syngodrv.Strict())
```

`Strict()`, or `?strict=true` in the address, has the driver ask the nodes the address names
and no other, whatever the cluster tells it. It still goes from one of them to another. It is
for a program that knows why it must not follow the cluster, and has a cost: when the nodes it
names are gone, it is served by none.

## Certificates

A node of a cluster always speaks TLS, and shows a certificate that the cluster's own
authority signed for the node's name and address. Give the driver the authority's certificate
with `syngodrv.Authority(file)`: every node of the cluster is then checked against it, those
the driver learns of later as well.

## Transactions

`Update` runs its function again by itself in three more cases than against a server, all of
which leave nothing written:

- the node that kept the transaction stopped being the one that orders the database's writes;
- the connection of the transaction was lost before its commit was sent;
- the node refused the commit because it is behind or cut off: the function runs again at
  another node.

The rule of `Update` is the one it always had: the function may run more than once, and must
have no effect outside the transaction that running it twice would repeat. A commit that was
sent and not answered is never sent again: its error is `syngo.ErrOutcomeUnknown`, as against
a server.

When a node says a transaction is over, it is over for the program as well: every later call
on that `Tx` returns `syngo.ErrTxDone` and sends nothing. A function that goes on after an
error of one of its calls writes nothing outside its transaction.

## Errors only a cluster reports

| Error | Means | A program |
| --- | --- | --- |
| `syngodrv.ErrNotFresh` | no node the driver could reach was able to answer as freshly as was asked | asks again a moment later, or asks through `db.Stale()` |
| `syngodrv.ErrNoMajority` | the nodes the driver could reach are cut off from most of their cluster | waits for the cluster, or asks through `db.Stale()` |
| `syngodrv.ErrNotComplete` | the whole answer cannot be given | reports it |
| `syngodrv.ErrClocksDisagree` | a write sets an expiry by a length of time while the clocks of two nodes disagree | sets the expiry as a moment, or reports it |
| `syngodrv.ErrPositionUnknown` | after an outage, a node that goes on alone does not hold something this program was told before by another | reports it: a person decides at the cluster which of the two is right. Nothing was done |
| `syngodrv.ErrPositionLost` | the cluster lost something this program was told of, which can only follow a loss of machines that a person at the cluster chose to go on without. Nothing of the request was done, and the error is told once | decides whether to ask again |
| `syngodrv.ErrOtherCluster` | an address leads to another cluster than the one the program first met, or to a server | fixes its address, or is started again where the cluster was founded anew |

Every other error is the one a server gives, and means the same.

## What is not as on a server

| On a server | In a cluster |
| --- | --- |
| a change of a user holds at once | it holds at every node as fast as that node hears of it, which is at once for the program that made the change |
| the pace a user is held to is one | each node counts for itself |
| an address waits after failed logins | each node counts for itself, so an address gets a few attempts more |
| a write the program's deadline overtakes was not done | it may have been ordered already: its error is then `syngo.ErrOutcomeUnknown` |
| `EnsureIndex` returns when the index is ready | for an index that is not unique it returns once the index is declared: each node builds it beside its work, and a node that has not finished answers without it, slower and right. A unique index is promised when `EnsureIndex` returns, as on a server |
| any name for a collection | a name that begins with `syngo.` is the cluster's own, and is refused |

## Not in the preview

Backups, restores, exports and imports through a cluster; identities by certificate; site
addresses; draining a node. They come with the release.
