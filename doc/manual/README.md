# SyngoDB Driver manual

`syngodrv` is the Go driver of SyngoDB Server 7. A program opens a database that lives behind a
server and uses it the way it would use an embedded one: the same collections, the same
queries, the same transactions, the same errors.

Two packages make a program:

| Package | What it holds |
| --- | --- |
| `github.com/syngodb/syngodrv` | the driver: connecting, the databases of a server, users, backups |
| `github.com/syngodb/syngo` | what a program writes with: conditions, orders, documents, index declarations, errors |

## Start here

| Page | What it is for |
| --- | --- |
| [Getting started](getting_started.md) | Connect, store, read and ask, in five minutes |
| [Connecting](connecting.md) | Addresses, logins, certificates, the pool of connections |

## The manual

| Page | What it covers |
| --- | --- |
| [Documents](documents.md) | Storing, reading, changing and removing documents; expiry; your own types |
| [Querying](querying.md) | Asking questions in Go; order, limits, pages; removing an answer |
| [SyngoQL](syngoql.md) | The query language: every word of it, with examples |
| [Indexes and full text search](indexes.md) | Making questions fast; unique values; searching text by its words |
| [Transactions](transactions.md) | Changing several documents as one |
| [Administration](administration.md) | Databases, users, identities, backup, restore, export, import |
| [Errors and limits](errors_and_limits.md) | Every error a program can tell apart, and what the server bounds |
| [Clusters](clusters.md) | SyngoDB Scale: one address for many nodes, reads that may be a little old, what differs from a server |

## Coming from version 6

| Page | What it covers |
| --- | --- |
| [Coming from version 6](coming_from_v6.md) | What a program written for the version 6 client must change |

## Beside the manual

| Where | What it is |
| --- | --- |
| `go doc github.com/syngodb/syngodrv` | every call of the driver, where it is declared |
| `go doc github.com/syngodb/syngo` | every condition, option and error |
| [The protocol](../protocol.md) | how the driver and the server speak, for whoever writes a driver in another language |
| The SyngoDB Server manual | running the server: its configuration, its users, its certificates |

The driver needs Go 1.26 or later. Beside the standard library it depends on the public package
`syngo` and on nothing else.

**Not released yet.** The driver speaks to SyngoDB Server 7, which is being built with it.
Until both are released, what this manual describes may still change.
