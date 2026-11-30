# SyngoQL

SyngoQL is the query language of SyngoDB: a question about the documents of one collection,
written as text. It is shaped like the WHERE clause everybody knows, followed by an order and a
window.

```
status = "open" and total > 100 order by total desc limit 10
```

A question written in SyngoQL and the same question built in Go ([Querying](querying.md)) are
one query: they get the same answer, by the same way.

## Where it is written

| Where | How |
| --- | --- |
| In a Go program | `collection.Query(text, syngo.Args{...})` |
| On the command line | `syngod query DATABASE COLLECTION TEXT --arg NAME=VALUE` |
| In the web pages of the server | the query box of a collection |

```go
q := orders.Query(`status = :s and total > 100 order by total desc limit 10`, syngo.Args{"s": "open"})
for doc, err := range q.All(ctx) {
    ...
}
```

The text is read by the server. A text that is not a query makes every answer fail with an
error that says where and why: see [When a text does not read](#when-a-text-does-not-read).

## The shape of a query

```
[ conditions ] [ order by ... ] [ limit n ] [ offset n ]
```

Every part may be left out. A text with no condition asks for every document, and an empty
text is a query: all the documents, in identifier order.

```
                                        -- every document
order by created desc limit 5           -- the five newest
status = "open"                         -- the open ones, in identifier order
status = "open" order by total desc     -- the open ones, the dearest first
```

Keywords ignore case (`AND`, `and`, `Order By`). Blanks and line ends are free. `--` begins a
comment that runs to the end of the line.

## Fields

A field is named by its path through the document:

```
age
address.city
order.customer.name
```

- Field names ignore case: `Status = "open"` and `status = "open"` ask the same.
- A name is letters, digits and underscores, and does not begin with a digit. Any other name
  goes between backquotes: `` `first name` = "Ann" ``, `` `unit-price` > 5 ``. A backquote
  inside such a name is written twice.
- A dot always separates two names, even between backquotes: a member whose own name holds a
  dot cannot be named.
- The words `and`, `or`, `not`, `true`, `false` and `null` begin a path only between
  backquotes: `` `not` = 1 ``.
- The identifier of a document is the field `_id`.

A field that holds a list is asked about like any other, and the condition holds when it holds
for any element of the list: `tags = "red"` finds the documents one of whose tags is red. A
path goes through objects only, never through the elements of a list.

## Values

| Written | Is |
| --- | --- |
| `"text"`, `'text'` | a text. Single or double quotes, with the escapes of JSON (`\"`, `\\`, `\n`, `\u00e9`) |
| `42`, `-7`, `3.14`, `1e6` | a number, written as JSON writes them |
| `true`, `false` | a boolean |
| `null` | nothing: what a missing field is |
| `[1, 2, 3]`, `{"a": 1}` | a list or an object, written as JSON, compared whole |
| `:name` | a parameter, whose value comes with the query |

A text in single quotes may hold double quotes as they are, and the other way round, which
suits a search for a phrase: `body matches 'storage "write ahead"'`.

## Comparisons

| Written | Holds when |
| --- | --- |
| `a = 1` | the field equals the value |
| `a != 1`, `a <> 1` | it does not: also when the document has no such field |
| `a < 1`, `a <= 1`, `a > 1`, `a >= 1` | the field is a value of the same kind and compares so |
| `a between 1 and 5` | the field is inside the range, both ends included |
| `a in (1, 2, 3)` | the field equals any of the values |
| `a is null` | the field is missing, or is null |
| `a is not null` | the field is there, and is not null |
| `a like "sm%"` | the text matches the pattern, ignoring case |
| `a starts with "sm"` | the text begins so, exactly |
| `a ends with "th"` | the text ends so, exactly |
| `a contains "x"` | a list has that element, or a text holds that piece |
| `a matches "words"` | the text holds the words: [full text search](#full-text-search) |

`not` goes before `in`, `between`, `like`, `starts with`, `ends with`, `contains` and
`matches`:

```
role not in ("admin", "owner")
age not between 13 and 19
name not like "test%"
```

### What compares with what

- **Values of different kinds are never equal and never ordered against each other.**
  `age > "10"` finds no document whose age is a number, and `age = "31"` does not find the age
  31. The kinds are numbers, texts, times, booleans, lists and objects.
- **Numbers compare by exact value.** `1` equals `1.0`, and `9007199254740993` is compared as
  written.
- **A text that is a timestamp is a time.** A string written as RFC 3339 writes a time
  (`2026-11-21T10:00:00Z`) compares and sorts by its instant, whatever its zone. A date as a
  person types it, `"2026-01-01"` or `"2026-01-01T08:30:00"`, is read as that instant in UTC
  when the field holds a time: `created >= "2026-01-01"`. A date alone is its midnight, so
  equality with a date finds that one instant: a day is asked for as a range.
- **A missing field and a null field are the same absence.** `a is null` holds for both, and
  so does `a = null`.
- **Text compares exactly**, capital letters and all. `like` is the one comparison that
  ignores case.

### Patterns

In a `like` pattern `%` stands for any run of characters and `_` for exactly one. The pattern
covers the whole text:

```
name like "ann"        -- Ann, ANN, ann
name like "an%"        -- begins with an, in any case
name like "%son"       -- ends with son
name like "%ar%"       -- holds ar
name like "j_n"        -- Jan, jon, JUN
```

A backslash before `%`, `_` or another backslash makes it stand for itself. Inside a quoted
text a backslash is itself written twice, so a pattern for "100%" reads `"100\\%"`. A pattern
that comes from outside the program is better given as a parameter: see
[Parameters](#parameters).

### Lists

```
tags = "red"                   -- one of the tags is red
tags contains "red"            -- the same
tags = ["red", "blue"]         -- the list is exactly that, in that order
tags in ("red", "blue")        -- one of the tags is one of those
scores > 90                    -- one of the scores is above 90
```

## Combining conditions

```
status = "open" and total > 100
status = "open" or status = "held"
not (status = "closed")
status = "open" and (priority = 1 or total > 1000)
```

`not` binds tightest, then `and`, then `or`. So `a or b and c` is read `a or (b and c)`.
Parentheses say otherwise, and cost nothing where they only make the meaning plain.

`true` and `false` are conditions by themselves: one holds for every document and the other
for none.

A condition may sit inside 199 parentheses and negations at the most.

## Full text search

```
body matches "storage engine"
body matches 'storage "write ahead" log* -draft' order by relevance() limit 20
```

`matches` finds the documents whose text holds **all** the words of the expression.
`matches any` finds those that hold **any** of them:

```
body matches any "postgres mysql sqlite"
```

The expression is words between blanks:

| Written | Finds a text that |
| --- | --- |
| `storage` | holds the word |
| `"write ahead"` | holds those words in a row |
| `log*` | holds a word that begins so |
| `storage~`, `storage~2` | holds the word, or one that is one edit away, or two |
| `-draft` | does not hold it |

Words are compared as their language makes them. In English, which is the language unless
one is named, `running` finds `runs`, and `the` is no word to look for. Another language is
named after the expression:

```
body matches "schnelle suche" language "de"
```

`language "none"` is no language at all: words are lower cased and lose their accents, and
nothing else.

The field is a text, or a list of texts searched as one. A search needs no index to be
answered, only to be answered fast: see [Indexes and full text search](indexes.md).

`order by relevance()` puts the documents that answer the search best first. The relevance of
a document grows with how often its text holds what the search looks for, and shrinks with the
length of the text. `order by relevance() asc` puts the worst first.

## Order

```
order by created
order by created desc
order by priority desc, created
order by address.city, name
```

`asc`, the lowest first, is the order unless `desc` is written. Several keys order in turn.

An answer has exactly one order: the keys of `order by`, then the identifier (the larger
first when the last key is `desc`). With no `order by` it comes in identifier order. So the
same question gets the same answer every time, and the identifiers a server gives sort by the
time they were made: the oldest first.

## Limit and offset

```
status = "open" order by created desc limit 20
status = "open" order by created desc limit 20 offset 40
```

`limit n` keeps the first n documents of the answer, and none for `limit 0`. `offset n` skips
n documents before them. Both come after the order, in either order, each once.

There is no other limit. An answer is as long as it is, and the server never cuts one short.
A program that shows an answer a screen at a time reads it page by page
([Querying](querying.md#page-by-page)) and needs no `offset` for it.

## Parameters

A value that comes from outside the program is given as a parameter, never pasted into the
text. A parameter is a colon and a name, and its value comes beside the text:

```go
orders.Query(`customer = :c and created >= :since`, syngo.Args{"c": customer, "since": since})
```

The value is any Go value a condition takes. A number stays the number it is, a `time.Time`
is a time, a text is a text whatever characters it holds. Nothing a user typed can change what
the query asks.

**A list.** A slice bound to `in :names` is the list of its elements:

```go
orders.Query(`status in :wanted`, syngo.Args{"wanted": []string{"open", "held"}})
```

Single values go between parentheses: `status in (:a, :b)`.

**A pattern.** A text somebody typed goes through `syngo.QuoteLike`, so that their `%` is a
percent sign and not "anything":

```go
users.Query(`name like :p`, syngo.Args{"p": syngo.QuoteLike(typed) + "%"}) // begins with it
```

**The window.** `limit` and `offset` take a parameter too:

```go
orders.Query(`status = "open" limit :n offset :skip`, syngo.Args{"n": 20, "skip": 40})
```

A parameter stands for a value. It cannot stand for a field name, for a keyword or for a piece
of the text.

On the command line a parameter is given with `--arg`:

```
syngod query shop orders 'status = :s and total > :t' --arg s=open --arg t=100
syngod query shop orders 'status in :w order by total limit :n' --arg 'w=["open","held"]' --arg n=20
```

A value that reads as JSON is that value (a number, `true`, `null`, a text between quotes, a
list), taken as it is written: a whole number is the number it says, however large. Any
other is the text as it is written.

## The order and the window, from Go

A query made from a text is a query like any other, and the calls that refine one work on it:

```go
q := orders.Query(`status = "open" order by total desc limit 10`)
q = q.Limit(50)                         // 50 in the place of 10
q = q.OrderBy(syngo.Asc("created"))     // this order in the place of the text's
page, err := q.Page(ctx, 25)            // read page by page
n, err := q.Count(ctx)                  // or counted
```

## When a text does not read

A text that is not a query is refused when the query is asked for an answer. The error is a
`*syngo.QueryError`, which `errors.Is` finds to be `syngo.ErrInvalidQuery`. It names the line
and the column and shows the place:

```
syngo: invalid query: line 1, column 10: expected a value after "=", found the word "and" (text goes between quotes)
	status = and age > 3
	         ^
```

```go
_, err := orders.Query(text).Explain(ctx)
var bad *syngo.QueryError
if errors.As(err, &bad) {
    fmt.Println(bad.Line, bad.Column, bad.Reason)
}
```

`Explain` answers nothing and reads nothing: it is the way to check a text at once, and it
says how the server would answer the query.

## Examples

**Comparing**

```
age >= 18
age between 18 and 65
status != "closed"
```

SyngoQL asks, and does not compute: there is no arithmetic, no function but `relevance()`, no
join and no grouping. A field is compared with a value, never with another field.

**Text**

```
email ends with "@example.com"
name starts with "Mc"
name like "mc%"
notes contains "urgent"
```

**Missing and present**

```
deleted is null
email is not null and verified = true
```

**Lists and nested objects**

```
tags contains "priority"
scores > 90
address.country in ("IT", "FR", "DE")
```

A path goes through objects, and not through the elements of a list: where `items` is a list
of objects, `items.sku` names nothing. What a question must find is kept where a path reaches
it, as a list of plain values beside the objects (`skus: ["A-100", "B-7"]`).

**Times**

```
created >= "2026-01-01" and created < "2026-02-01"
expires < :now
```

**Identifiers**

```
_id = "u1"
_id in ("u1", "u2", "u3")
_id >= :floor
```

A document found by its identifier, and a range of identifiers, need no index.

**Putting it together**

```
-- the open orders of one customer, the newest first
customer = :c and status in ("open", "held")
order by created desc
limit 20

-- articles that speak of both words, the best first, drafts left out
body matches "storage engine" and not (status = "draft")
order by relevance()
limit 10

-- everybody who never logged in, or not this year
last_login is null or last_login < "2026-01-01"
order by name
```

## The text, in full

```
query     = [ filter ] [ "order" "by" key { "," key } ] [ "limit" n ] [ "offset" n ]
filter    = and { "or" and }
and       = unary { "and" unary }
unary     = "not" unary | "(" filter ")" | "true" | "false" | predicate
predicate = field ( "=" | "!=" | "<>" | "<" | "<=" | ">" | ">=" ) value
          | field [ "not" ] "in" ( "(" [ value { "," value } ] ")" | param )
          | field [ "not" ] "between" value "and" value
          | field "is" [ "not" ] "null"
          | field [ "not" ] "like" value
          | field [ "not" ] ( "starts" "with" | "ends" "with" | "contains" ) value
          | field [ "not" ] "matches" [ "any" ] value [ "language" value ]
value     = string | number | "true" | "false" | "null" | param | array | object
array     = "[" [ literal { "," literal } ] "]"
object    = "{" [ string ":" literal { "," string ":" literal } ] "}"
param     = ":" name
field     = name { "." name }
key       = field [ "asc" | "desc" ] | "relevance()" [ "asc" | "desc" ]
n         = number | param
```

`limit` and `offset` may come in either order. A list or an object is written out in full: no
parameter stands inside one.

## Coming from version 6

The language is new. A query kept as text for SyngoDB 6 must be written again:

| Version 6 | Version 7 |
| --- | --- |
| `.where(a = 1)` `.and(b = 2)` | `a = 1 and b = 2` |
| `.or(c = 3)` | `or c = 3`. `and` binds tighter than `or`: use parentheses |
| `.whereNot(a = 1)` | `not (a = 1)`, or `a != 1` |
| `.andGroup()` ... `.endGroup()` | `and ( ... )` |
| `a in ["x", "y"]` | `a in ("x", "y")` |
| `a exists true`, `a exists false` | `a is not null`, `a is null` |
| `a hasSubstring "x"` | `a contains "x"` |
| `a startsWith "x"`, `a endsWith "x"` | `a starts with "x"`, `a ends with "x"` |
| `body matchesAny "words"` | `body matches any "words"` |
| `.sortBy(f asc)` `.thenBy(g desc)` | `order by f, g desc` |
| `.sortBy($textScore desc)` | `order by relevance()` |
| `.limit(n)` `.skip(m)` | `limit n offset m` |
| `.usingIndex(name)` | gone: the server chooses the index |

An equality on a field with a text index ignored case in version 6. In version 7 `=` compares
exactly, always, and `like` is how case is ignored: `name like "ann"`.
