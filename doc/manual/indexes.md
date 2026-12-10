# Indexes and full text search

An index makes the questions it serves fast. It never changes what they answer: a question means
the same with an index, without one, or while one is being built.

```go
users.EnsureIndex(ctx, syngo.Index{Name: "by_age", Fields: []string{"age"}})
users.EnsureIndex(ctx, syngo.Index{Name: "open", Fields: []string{"status", "created desc"}})
users.EnsureIndex(ctx, syngo.Index{Name: "email", Fields: []string{"email"}, Unique: true})
users.EnsureIndex(ctx, syngo.Index{Name: "name", Fields: []string{"name fold"}})
notes.EnsureIndex(ctx, syngo.Index{Name: "words", Fields: []string{"body text"}})
```

`EnsureIndex` does nothing when the index is there already, so a program declares its indexes
at every start. An index is built while the database goes on being read and written, and
`EnsureIndex` returns when it is ready. When the program's context ends first, `EnsureIndex`
stops waiting and the build goes on in the server. A build also goes on when the program
leaves, and when the server is started again.

A build writes, and counts as a writer for a transaction that is open meanwhile: one that
counted the collection can lose to it, as it would to another program. `Update` runs its function
again by itself; a `Commit` by hand returns `syngo.ErrConflict`. It is so on a server and in a
cluster alike; a cluster builds an index in steps beside its requests, so a transaction of several
requests meets it more often there.

Declaring an index is a writer's (`syngodrv.Write`).

## What to declare

| Declared as | Serves |
| --- | --- |
| `"age"` | equality, ranges and order on the field |
| `"status", "created desc"` | the first fields held to a value, then a range or an order on the next |
| `"address.city"` | the same on a member of an object |
| `"tags"` (a field that holds lists) | equality and ranges on any element |
| `"name fold"` | `like`, which ignores case; and `=` or `in` with a text, which still compare exactly |
| `"body text"`, `"body text de"` | full text search, in English or the language named |

A document found by its identifier, a range of identifiers, and identifier order need no index.

An index has a name of 1 to 255 bytes, and 16 fields at the most. Declaring again an index that
exists is not an error. Declaring one under a name that another definition holds is, with an
error that is `syngo.ErrInvalidIndex`: drop the old one first.

## Unique values

`Unique: true` makes the index a rule as well: no two documents hold the same value. The write
that would break it fails with an error that is `syngo.ErrDuplicate`, and says who holds the
value:

```go
_, err := users.Insert(ctx, User{Email: "ann@example.com"})
var dup *syngo.DuplicateError
if errors.As(err, &dup) {
    fmt.Println(dup.Index, dup.Holder) // the index, and the document that has the value
}
```

Each element of a list counts as a value. A field that is missing, null or an empty list is not
constrained. A document that has expired holds nothing.

Over several fields, each combination of values counts as one. When more than one of the fields
holds a list, a document may hold at most 1,024 combinations: one that holds more is refused.

A unique index that the present documents already break is refused when it is declared, with
a `*syngo.DuplicateError`, and is not kept. So is one for which a present document holds more
than 1,024 combinations, with a `*syngo.DocumentError`.

## Looking at them

```go
defs, err := users.Indexes(ctx)     // what is declared
plan, err := query.Explain(ctx)     // whether a query uses one
err = users.DropIndex(ctx, "by_age")
```

An index holds exactly what the documents call for, after every write and after every crash:
there is nothing to rebuild or sweep. `RebuildIndex` exists as a repair, and builds the new one
before the old one goes. For an index that is not there it returns `syngo.ErrNotFound`.
Dropping an index that is not there is not an error.

Indexes are declared through the collection of the database, not inside a transaction. A
collection has at most 64 of them, unless the configuration of the server says otherwise
(`limits.indexes`): every write keeps every one.

## Full text search

```go
notes.Where(syngo.Matches("body", `storage "write ahead" log* -draft`)).
    OrderBy(syngo.Relevance()).Limit(20)
```

```
body matches 'storage "write ahead" log* -draft' order by relevance() limit 20
```

`Matches` finds the documents whose text holds all the words of the expression. `MatchesAny`
(`matches any` in SyngoQL) finds those that hold any of them.

### The expression

| Written | Finds a text that |
| --- | --- |
| `storage` | holds the word |
| `"write ahead"` | holds those words in a row |
| `log*` | holds a word that begins so |
| `storage~`, `storage~2` | holds the word, or one that is one edit away, or two |
| `-draft` | does not hold it |

The field is a string, or a list whose strings are searched as one text. Any other value
satisfies no search.

### Languages

Words are compared as their language makes them: in English, `running` finds `runs`, and `the`
is dropped. The language is the search's, English unless one is named:

```go
syngo.Matches("body", "schnelle suche", "de")
```

```
body matches "schnelle suche" language "de"
```

`"none"` is no language at all: words are lower cased and lose their accents, nothing else.

### Relevance

`syngo.Relevance()` (`order by relevance()`) puts the best answers first. The relevance of a
document grows with how often its text holds what the search looks for, and shrinks with the
length of the text. It is worked out from the document and the search alone, so it does not move
when other documents are written, and an answer ordered by it is read page by page like any
other. `syngo.Relevance().Reverse()` puts the worst first.

### Making it fast

A search needs no index to be answered, only to be answered fast:

```go
notes.EnsureIndex(ctx, syngo.Index{Name: "words", Fields: []string{"body text"}})         // English
notes.EnsureIndex(ctx, syngo.Index{Name: "woerter", Fields: []string{"body text de"}})    // German
notes.EnsureIndex(ctx, syngo.Index{Name: "mine", Fields: []string{"owner", "body text"}}) // inside one owner
```

An index serves the searches of the language it was declared with. One field of an index may
be declared so.
