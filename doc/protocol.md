# The SyngoDB Server protocol, version 1

**Version 1, as SyngoDB Server 7.0.0 speaks it, and promised from there on.** A server of any
later release serves a client that speaks version 1 as this page says, and a client of any
later release is served by a server of 7.0.0. What that promise holds, what may be added
without a new version and what takes one is in "Versions, and what is promised" below. The
messages are defined in [`wire/syngo.proto`](../wire/syngo.proto), and the driver's package
`wire` writes and reads them.

It is our own protocol. The measurements that decided it are in the server's plan: a read costs
10 µs through it and 46 µs through gRPC.

## In one page

- A client opens a connection, says hello, and logs in once. The connection is then a
  **session** with the server, and every request names the database it is for: a program that
  uses several databases of one server needs one pool of connections, not one for each.
- A session carries **one request at a time**: a request, then its answer. A driver that wants
  more at once keeps more connections (a pool).
- A **transaction lives on its session**: from `Begin` to `Commit`, everything the session sends
  is part of it, in the database its `Begin` named.
- An answer too large for one message is **pulled**, batch by batch. Between two batches the
  session can send something else, so a program can write inside the loop that reads a query.
- A condition travels **as a description**, a query text **as text with its arguments beside
  it**. Nothing a program gives is ever pasted into a text.
- Every value (an operand, an argument, a document) is **JSON text**. The server checks it.
- An error has a **code** a program can tell apart, which the driver turns back into the very
  error the embedded library returns.

## Transport

| | |
| --- | --- |
| TCP | with TLS. Without TLS only on the loopback address, unless the server is told otherwise |
| Unix socket | optional, without TLS: the file's permissions say who may connect |

A client certificate, when the server accepts or requires one, is shown when the connection is
made. It is then the identity of the session, and `Hello` carries no password. The server asks
one of three things of it, by a setting:

| The server's setting | What a client does |
| --- | --- |
| off | shows no certificate (one that is shown is not looked at), and says who it is with a user and a password |
| accepted | shows a certificate and is the identity it is, or shows none and gives a user and a password |
| required | shows a certificate: without one the connection ends while it is made |

- **A certificate is checked twice.** While the connection is made: the deployment's authority
  signed it, it holds today, and it is a client's. Then, at `Hello`: the name it carries and
  the fingerprint of its key are an identity's (see "Identities" below). A certificate that
  may sign others is an authority's, the deployment's own included, and never a client's.
- **A certificate that is shown and is no identity is refused**, `UNAUTHENTICATED`, whatever
  password comes with it: it is not given a second try. It counts as a failed login of its
  address.
- The Unix socket has no TLS and takes a user and a password, whatever is asked of the
  certificates on TCP.
- **Where certificates are required, nobody comes as far as a password from another machine.**
  The login of the web listener then takes a name and a password from the machine itself
  only, as the socket does.

A TLS connection asks for the protocol by its name, `syngo` (ALPN). A client of anything else,
the driver of SyngoDB Server 6 among them, is refused while the connection is made, and never
left to wait for an answer that would not come.

## Frames

Everything travels in frames. A frame is a header of 13 bytes and a payload:

| Bytes | What |
| --- | --- |
| 4 | the length of the payload, big endian |
| 1 | the kind of frame, and one flag: "the message goes on in the next frame" |
| 8 | the number of the request the frame belongs to, big endian |

| Kind | From | Payload |
| --- | --- | --- |
| `HELLO` | client | a `Hello` |
| `WELCOME` | server | a `Welcome` |
| `REQUEST` | client | a `Request` |
| `RESPONSE` | server | a `Response` |
| `CANCEL` | client | none: the request of that number is to stop |

- **A message larger than a frame** is cut into several frames of the same kind and number, all
  but the last with the flag set. A frame is at most 1 MiB (64 KiB before the login), so that
  no connection holds more than that for a peer that has said nothing useful yet. A whole
  message is at most what `Welcome` says, which follows the server's limit for a document.
  (This driver believes a welcome that says a frame of 1 KiB to 1 MiB and a message of 1 KiB
  to 1 GiB, and refuses any other.)
- **A hello is one message of 64 KiB at the most**, whatever the way of logging in: so much
  and no more is what a stranger can have a server hold for a connection that has proved
  nothing. A longer one is answered `TOO_LARGE` and the connection is closed. A way of
  logging in that is added later, and whose proof is longer, sends the rest in messages
  after the hello, which the version that brings it defines.
- **Such a message is announced.** Before its frames goes one more, of the same kind and
  number and with the flag set, whose payload is the length of the whole message: 8 bytes, big
  endian. The reader knows what is coming before it has taken any of it: a message longer than
  it accepts is refused there, and a server that has no room for a large request leaves it in
  the network until it has. The frames that follow hold exactly what was announced: more, or
  less, is not a message. Nor is a length of zero, or a frame that says it goes on and holds
  nothing. A message that would fit in one frame may be announced and sent in several. One
  that is announced longer than `Welcome` allows is answered `TOO_LARGE` and the session is
  closed: nothing of it is read, so nothing can follow it. The server ends its own side
  first and gives the client two seconds to read the answer and to close, passing over what
  still comes: a client that is still sending reads it on every system. A frame whose header
  says more than a megabyte is no frame at all, and is answered by nothing.
- **A request that is announced and not taken is answered once it has passed.** When the user
  may not send a request so long, or no room came for it in time, the server reads the frames
  of the message, keeps none of them, and then answers with the reason (`TOO_LARGE`, `BUSY`):
  the session goes on, and nothing was done. It does not answer before the whole message has
  come: a client that is cut off while it still sends never reads what it was told. The
  message has as long to pass as a session may stay silent, and its frames are held to what
  was announced: a session that sends less, more, or too slowly is closed.
- **Request numbers** are chosen by the client: the first is 1 or more, and each is greater
  than the one before. **0 is the number of no request.** An answer carries the number of its
  request. A number is eight bytes: a connection does not run out of them, however long it
  lives and however much it is asked. The number of the `HELLO` frame is the client's choice
  as well and is carried by its answer; it is not a request's, and the first request need
  not be greater than it (this driver numbers its hello 0).
- A frame that is not one of these, or that comes out of turn, ends the session: so the
  server holds a client. (This driver passes over an answer under a number it does not wait
  for, and holds every answer it takes to the kind its request is answered with.) The kind is
  the low seven bits of its byte, and only the five kinds above are ever sent in version 1:
  another kind, like another flag, comes with another version.

## The session

1. The client sends `Hello`: the versions of the protocol it speaks, who it is (for the log), and
   a user and password unless its certificate is its identity. **A way of logging in that the
   server does not know is answered `UNSUPPORTED`**, with the version the server speaks, and
   is no failed login: the client says how it proves who it is before it knows what the
   server speaks, so a way that is added later must be told from a wrong password by a
   server of before. The fields 5 to 15 of `Hello` are the ways of logging in, and 5 is the
   password. Such a hello is answered so before anything else of it is looked at, a
   certificate that was shown with it included.
2. The server answers `Welcome`: the version both will speak, the role of the session, and the
   limits the client must keep to (frame, message, idle time, open answers, and the length of
   a request when the role allows less than a message). Or it answers an error and closes:
   a frame of kind `RESPONSE`, under the number of the hello, whose `Response` holds the
   `Error`. Where the error names a version of the protocol, it does so in its words.
3. Requests and answers follow, one at a time.

- **The role is read at every request**, a `Commit` included. A user whose role changes loses
  what they lost at once, on sessions that are already open.
- **A session ends with what it came in with.** One that came in with a password is that
  user's for as long as the password is: when the user is given another, or is removed, the
  session is nobody's. So is one that came in with a certificate, when its identity is given
  another or is removed. The server closes such a session at once when it waits for a
  request. One that is being served a request is answered first, and closed then: the answer
  is `UNAUTHENTICATED` unless the request was already done. A transaction it had open is given
  up.
- **Keep alive.** A session silent for longer than `Welcome` says is closed. `Ping` is a
  request like any other, and is how a pool keeps an idle connection and learns that one died.
  A `CANCEL` frame is not the session speaking, and does not count.
- **After a failed login, the next logins of its address wait**, a delay that grows; no user
  and no address is ever closed. The delay is counted for the address the logins come from
  (for an address of IPv6, its network of 64 bits): 100 ms after one failure, twice as long
  after each more, 5 seconds at most, and forgotten a minute after the last. The failed login
  itself is answered as soon as it was checked.
- **The logins of such an address wait one after the other**, each one delay after the one
  before: an address has one password checked every delay, however many connections it
  opens. A login whose turn lies further ahead than a connection has to say who it is, is
  answered `BUSY` at once.
- **A login that shows a ticket waits for none of this.** `Welcome` gives a session that
  logged in with a password a ticket (field 9), and a client shows it with that password
  when it opens more connections (field 3 of the password in `Hello`): the connections of a
  program that is logged in are told from the guesses of whoever shares its address, and
  are not held up by them. A client that shows none, or one the server does not know (it was
  started again, the user was given another password), is served like any login: it waits
  its turn, and its welcome gives it a ticket. The ticket proves nothing: the password is
  checked all the same. It is bytes that mean something to the server that gave them and to
  nobody else, the same for every session of the user while the password stays. A client
  keeps it in memory only, with the password it belongs to. A server may give none. A ticket
  is 256 bytes at the most (this server's is 32): a client keeps no longer one.
- **Passwords are checked a few at a time.** A login that could not be looked at within the
  time a connection has to say who it is (10 seconds) is answered `BUSY`.
- **An answer must be taken.** A client that takes no part of an answer for 30 seconds loses
  the session.

## Requests

| Request | Answer | Embedded call |
| --- | --- | --- |
| `Get` | a document | `Get` |
| `Exists` | yes or no | `Exists` |
| `Count` | a number | `Count` of a collection |
| `Put` with a mode | the identifier | `Put`, `Insert`, `Replace` |
| `PutBatch` | the identifiers | `PutMany` |
| `Patch` | done | `Patch` |
| `Modify` | done | the second half of `Modify` (below) |
| `Delete` | done | `Delete` of a document |
| `Query` | a batch, a number, a page or a text | every way a query answers |
| `Next`, `CloseCursor` | the next batch, done | the loop over an answer |
| `Begin`, `Commit`, `Rollback` | done | the same |
| `EnsureIndex`, `RebuildIndex`, `DropIndex`, `Indexes` | done, the list | the same |
| `Collections`, `DropCollection`, `Stats` | the list, done, the figures | the same |
| `EnsureDatabase`, `DropDatabase`, `Databases` | done, the list | none: an embedded database is a directory |
| `PutUser`, `RemoveUser`, `Users`, `SetPassword` | done, the list | none: an embedded database has no users |
| `PutIdentity`, `RemoveIdentity`, `Identities` | done, the list | none |
| `Backup`, `Export` | a part of a stream | `Backup`, `Export`, to a writer |
| `Restore`, `Import`, then `Part`, then `End` | done, and for an import its report | `Restore`, `Import`, from a reader |
| `Compact`, `Measure` | done, a number | `Compact`, and none |
| `Kept`, `BringBack`, `Discard` | the list, done | none |

**A request says what its server must know.** `needs` is the lowest version of the protocol
that serves the request rightly, and a server that speaks a lower one on the session answers
`UNSUPPORTED`, with nothing done. A client leaves it out for what version 1 serves. It is for
what is added later and must not be passed over: a field that changes what a request means
(a write that is made only if something holds) would be ignored by a server of before, and
the request served as if it were not there. Such a request carries the version that brought
the field, and a server of before refuses it instead. It does so also for a request that it
cannot read at all, as far as it can read what the request needs: a later version may change
what a request holds, and the session of such a request goes on like any other.

Every request but those of the last three rows names its database. **A database is made on
purpose**, with `EnsureDatabase`: one that is only named is answered `NO_DATABASE`.

`Databases` answers with the names, or, when it asks for details, with each database's name,
since when it is one, and what it takes on disk.

## A database as a stream

**Out.** `Backup` answers with the database as bytes that `Restore` reads back, and `Export`
with lines of JSON that `Import` reads back. Either is the database as it was when the
request came, whatever is written meanwhile, and is **pulled like the answer of a query**: a
part, and a cursor when more follows, which `Next` pulls and `CloseCursor` gives up. The
session may ask other things between two parts. A stream that is not pulled for as long as an
answer may wait is given up, and pulling it then is answered `STALE`. Both are a reader's: a
backup holds nothing a reader cannot read. The backup of a server that is encrypted is
encrypted with that server's passphrase.

**In.** `Restore` and `Import` begin an **upload**. `Part` sends its next bytes, and is
answered once the server has taken them, which is what holds back a client the server's disk
cannot follow. `End` ends it.

- **A session has one upload at a time**, and none inside a transaction. Between two parts it
  may ask other things.
- **What is open holds room.** A stream that is being pulled and an upload hold memory for as
  long as they last: what a stream is written through and the document it stands on, the
  line an import is in the middle of, what a restore has in its hands. That is counted, and
  kept inside half the room the server has for its requests. One that finds no room is
  answered `BUSY` with the time to wait, and nothing was done: a `Backup`, an `Export` or a
  `Restore` that was to begin, or a `Part` whose line is longer than any before it, is sent
  again as it was. This driver waits and sends it again by itself.
- **Nothing is kept of an upload that does not end well**: one that fails, one that `End`
  gives up (`abandon`), one whose session ends, one that is sent nothing for as long as a
  transaction may stay idle. A `Part` or an `End` of an upload that is no longer there is
  answered `STALE`.
- **A restore is all or nothing.** The backup is built beside the databases while it comes,
  and `End` gives it the name in one step. A database that was there under the name is
  replaced at that moment: what sessions had open on it (answers, transactions, page tokens)
  ends with `STALE`, and it is kept for a time (below). What is no backup, or was cut short
  or altered, is answered `BACKUP`, and nothing is changed.
- **A backup of another server** that was made under another passphrase is restored by giving
  that passphrase with `Restore`; a wrong or missing one is answered `PASSPHRASE`. What is
  restored is encrypted with the passphrase of the server it is restored on. A backup that is
  not encrypted is encrypted on the way into a server that is. A server that is not encrypted
  refuses an encrypted backup (`BACKUP`).
- **An import has two forms.** Without `replace` its lines are added to the database as it
  is, which a writer may ask: a line the server refuses stops it, what came before stays, and
  the `Part` that brought the line is answered with the report, which names the line. With
  `skip_refused` such lines are passed over and listed. With `replace` the lines become the
  database, all or nothing, as a restore does, which is an administrator's.
- **An export says where it ends**: its last line says how many lines it holds. With
  `replace` only a whole export is taken, one that came to that line with so many lines:
  what was cut short, even between two lines, and what no export wrote, is answered `BACKUP`
  and changes nothing. Its lines can still be added to a database.
- **A line is as long as a document may be**, and little more: a longer one is refused like a
  line whose document is too large, and is not held while it comes. Every text of a report is
  short: a refusal says why in a few words, never at the length of what it refused.
- **The disk.** A restore or an import is not begun, and does not go on, when the disk of the
  data has less room left than the server keeps free: it is answered `NO_SPACE`, and nothing
  is changed.

**What is kept.** A database that is replaced, by a restore or by an import with `replace`,
is kept for an undo, for as long as the server is set to: seven days unless its operator said
otherwise, and not at all when the server is set to keep nothing. `Kept` lists what is kept,
each with a number, the database it was, when it was replaced, until when it is kept, and what
it takes on disk. `BringBack` gives the name back to what is kept under a number: what the
name stands for at that moment is kept in its turn. `Discard` removes it now. A number nothing
is kept under is answered `NO_KEPT`. **A drop keeps nothing**: `DropDatabase` removes the
database at once, and with it what was kept of it.

**Looking after a database.** `Compact` has it give back the room of what was removed.
`Measure` sets right what the server takes for the largest document of a collection (see
"Room" below): it only ever rises otherwise, and a collection whose large documents are gone
is read as carefully as when it had them. All these are an administrator's.

**Users** are the server's, and not a database's: a user has one role, on every database.

- `PutUser`, `RemoveUser` and `Users` are an administrator's. `PutUser` makes a user or changes
  one: a role that is not stated keeps the role, an empty password keeps the password, and a
  new user is given both. Names are told apart without regard to case.
- **One administrator always remains**: a change that would leave none is answered
  `LAST_ADMIN`. The name of no user is answered `NO_USER`.
- **What a removed user has open is closed at once, and so is what came in with a password
  the user no longer has.** A role that changes alone closes nothing, and holds from the next
  request of every session.
- `SetPassword` is every user's, for the user of the session, and asks for the password the
  user has. A wrong one is a failed login: counted, answered `UNAUTHENTICATED` after the same
  delay, and the session goes on.
- **Whoever changes their own password stays**: the session that asked, by `SetPassword` or
  by a `PutUser` of its own user, is of the new password. Every other session of the user
  ends. A driver logs in with the new password from then on, and lets go of the connections
  it made with the old one.
- **A password travels in these requests as it does in `Hello`, and nowhere else.** No answer
  holds one, or what the server keeps of one: `Users` lists names and roles. A password is 1
  to 72 bytes, none of them zero. A name is 1 to 255 bytes of valid UTF-8 without a control
  character.

**Identities** are clients the server knows by their certificates: a name, a role, and the
fingerprint of the certificate's key. They are a kind of their own beside the users: a user and
an identity may carry one name.

- `PutIdentity`, `RemoveIdentity` and `Identities` are an administrator's. `PutIdentity` makes
  an identity or changes one: a role that is not stated keeps the role, an empty fingerprint
  keeps the fingerprint, and a new identity is given both. The name of no identity is
  answered `NO_IDENTITY`.
- **The fingerprint** is `sha256:` and the 64 hexadecimal digits of the SHA-256 of the key the
  certificate states (its `SubjectPublicKeyInfo`). It says which certificate, and lets nobody
  in: `Identities` lists it.
- **Another fingerprint is another certificate.** What the one before has open is closed at
  once, and it is nobody from then on, with no list of revoked certificates and whatever its
  dates say. The same holds for an identity that is removed.
- **One administrator always remains**, users and identities counted together where the
  server looks at certificates. Where it looks at none, an identity is somebody nobody can
  be: it is not counted, and the last user who is an administrator stays.
- A session that came in with a certificate has no password: `SetPassword` is answered
  `FORBIDDEN`.

**What a request may be.** Each bound is a setting of the server with a default, and a request
beyond one is answered `TOO_LARGE`, with nothing done and the session kept:

- **What it describes.** The lists of a request (documents, conditions, arguments) take 8 MiB
  at most once they are read, beside the bytes of the message. A message of a few megabytes
  that says "two million conditions" is refused before the memory is taken.
- **What its answer would be.** `PutBatch` answers with an identifier for each document, in
  one message: a batch whose identifiers would not fit is refused before anything is stored.
  This driver cuts what `PutMany` is given into batches that fit, inside one transaction.
- **Conditions** nest 200 deep at most. It is the bound of the public package
  (`syngo.MaxCondDepth`): a program cannot make a condition that cannot travel, and an
  embedded database refuses the same ones.
- **A user who may only read** sends no request longer than those lists and a megabyte (9 MiB
  with the defaults). `Welcome` says so to such a user (`max_request`), and this driver
  refuses a longer request itself, with the reason, without sending it. The server holds
  every request to the role its user has at that moment, whatever the welcome said: a longer
  request that is sent all the same passes unread and is answered `TOO_LARGE`. Since the
  role may have changed after the welcome, this driver refuses by the welcome of a new
  connection only, and tries the request on one when the connection it had waited in the pool.

**What a server may make a client wait for, and what it ends.** All of these are settings of
the server, and a client needs to know only what it is told:

- **Room.** The server has a budget of memory for the requests it serves at once. A message
  longer than 64 KiB waits for room before the server reads it, and again before it is served;
  an answer waits before it is made. **A request that reads documents of a collection that
  holds large ones waits for room before it reads**: the size of a document is not known
  before it is read, so room is made for the largest the collection ever held. A request that
  rewrites a document it did not send (`Patch`, `Modify`) is counted as a write of that size.
  Nothing is asked for the documents of a collection of small ones, however many requests
  come at once; an answer larger than 64 KiB waits for its own room, whatever it is made of.
  The client sees a request that takes longer. A request that finds no room for as long as a
  session may stay silent is answered `BUSY`, with nothing done, on a session that goes on:
  this driver sends it again, for as long as the program's context lasts.
- **A rate.** A user who makes more requests a second than it may is answered `BUSY` with the
  time to wait, and nothing is done. This driver waits that long and sends the request again.
- **A full server** answers the hello with `BUSY` and closes the connection.
- **Time.** A message that has begun has 30 seconds for each megabyte, to arrive and to be
  taken: a client that stops in the middle of one loses its session. A transaction that is
  asked nothing for 2 minutes, or is kept for more than an hour, is ended by the server: what
  is asked in it afterwards is answered `TX_EXPIRED`, until the client commits it (which is
  answered so too) or rolls it back. An answer that is not pulled further for 5 minutes is
  given up, and pulling it then is answered `STALE`.
- **What transactions hold.** What a transaction wrote and what it remembers of its reads stay
  in the server's memory until it ends. One transaction has a bound of its own (64 MiB by
  default), past which its next read or write is answered `TOO_LARGE`. What all of them hold
  together, beyond 64 KiB each, is counted in the budget above: a transaction that finds no
  room there is ended by the server, and what is asked in it afterwards is answered
  `TOO_LARGE`, until the client commits it (which is answered so too) or rolls it back. One
  transaction alone is never ended for this. The commit of a transaction that is counted
  waits for room as a long message does, and is answered `BUSY` when it finds none in time:
  nothing was done, the transaction is still open, and the commit is sent again.

## Queries

A `Query` says what is asked and what kind of answer is wanted:

- **What is asked**: conditions (`Cond`, a tree of comparisons exactly as `syngo.Cond` describes
  it), or a text of SyngoQL with a value for each of its parameters. Then the order, the limit,
  the offset and the page token, each as a field of its own.
- **The answer wanted**: the documents, their identifiers, their number, one page, the first
  document alone, their removal, or the explanation of how the query would be answered.
- **What is set replaces what the text stated**, also when it is set to nothing: an order of no
  field, an offset of zero, a limit taken away. Each of the three says whether it was set.
- **The first document is the server's to find.** A text may limit its answer to no document,
  which a client that added "one at most" would overrule without knowing.

**Pulled answers.** Documents and identifiers come in batches. A batch holds as many as fit in
about 256 KiB, and at least one. When there are more, the batch names a **cursor**:

- `Next` pulls the following batch, `CloseCursor` gives the answer up.
- The whole answer is read from one moment of the database, however long the client takes.
- A cursor belongs to its session. Outside a transaction a driver keeps the connection out of
  its pool until the answer ends. Inside a transaction the session goes on with other requests
  between two batches: that is what lets a program write inside its loop.
- The server bounds how many cursors a session holds (`Welcome` says how many) and how long one
  may stay unread. A cursor it gave up answers `STALE`.

**Pages.** A page token is made by the server and signed by it: a token that was changed on its
way through a browser is refused, not obeyed. A page is one message: it holds 10,000 documents
at most, and one whose documents would not fit in a message is answered `TOO_LARGE`, for the
program to ask for smaller pages. A page is read at one moment of the database, like any answer.

## Transactions

- `Begin` puts the session in a transaction; `Commit` or `Rollback` ends it. A transaction can
  be begun read only: it is then never checked against others.
- `Update` is the driver's: it begins, runs the program's function, commits, and when the
  commit answers `CONFLICT` it runs the function again, as the embedded library does.
- **A function that keeps losing still finishes.** The `Begin` of an attempt that runs again
  says so (`again`), on the session whose last commit lost. The server then gives it its turn,
  as the embedded library gives one to a function it runs again: it waits for the turn of what
  it lost on, and after a few losses in a row it runs alone. The turn is held for a moment
  only (50 ms): the function runs a network away.
- A transaction left open is ended by the server after a time, or when its connection dies. A
  transaction that lived longer than the server could follow answers `TX_EXPIRED`.
- **A commit whose answer never came** (the connection died after the request left) is reported
  as `syngo.ErrOutcomeUnknown`, and is never sent again by the driver: the write may have been
  made. The same holds for any single write.

## `Modify`

Embedded, `Modify` reads a document, runs the program's function on it and writes the result as
one. Through a server the function runs at the client, so:

1. The driver sends `Get` and asks for the **stamp** of the document: a few bytes the server
   makes from the stored document, which mean nothing to the client.
2. It decodes the document into the program's value, and encodes that value **before** and
   **after** the function ran.
3. It sends `Modify` with the stamp and the two texts. The server gives the stored document the
   difference between them, exactly as the embedded library does, **if the document still has
   that stamp**. What the program's type does not declare stays in the document.
4. Otherwise the server answers `STALE`, and the driver starts again at 1. After three such
   answers it does the same inside an `Update`, which is sure to finish.

Two round trips, and the server holds nothing between them. The stamp is not the revision: a
revision begins again at 1 when a document is deleted and stored anew.

## Errors

An `Error` has a code, a message for people, and for some codes a detail (which index and which
document for `DUPLICATE`, where in the text for `INVALID_QUERY`).

| Code | The driver returns |
| --- | --- |
| `NOT_FOUND` to `CORRUPT` | the error of the public package with that name (`syngo.ErrNotFound`, `*syngo.DuplicateError`, ...) |
| `UNAUTHENTICATED`, `FORBIDDEN`, `NO_DATABASE`, `NO_USER`, `NO_IDENTITY`, `LAST_ADMIN`, `NO_KEPT`, `NO_SPACE`, `BACKUP`, `PASSPHRASE` | errors of the driver |
| `STALE` | the driver's concern for a stamp; for a cursor, a token, a transaction or an upload, an error of the driver that says what was lost |
| `BUSY` | nothing: the driver waits as long as the answer says, and sends again |
| `CANCELLED` | the error of the program's context |
| `UNSUPPORTED`, `PROTOCOL`, `INTERNAL` | errors of the driver, with the server's message |
| `NOT_FRESH` to `POSITION_LOST` | said by a cluster alone: see "A cluster". Until this driver speaks to clusters it reports each as an error of the server, with its words and its number |

## Stopping a request

- A request says how long its client will wait. The server stops working when that has passed.
- A `CANCEL` frame stops the request of the number it carries, which then answers `CANCELLED`.
  One that arrives after the answer left changes nothing. The session goes on either way.
- A connection that ends while a request is served stops the request: nobody waits for it.
- `CANCEL` is the only thing a client may send before its answer. Any other frame ends the
  session: a client that sends its next request without waiting is refused at the second.

## Versions, and what is promised

- `Hello` states a range of versions and `Welcome` picks the highest both know. A server that
  shares none answers an error that names what it speaks.
- **A server speaks every version it ever spoke.** A client of version 1 is served by every
  later server as this page says.

**What never changes in version 1**: the frame and its header; the five kinds of frame; the
numbers of the fields, of the kinds of request and of answer, and of the codes that are
there, and what each means; that a value is JSON text; that a request is answered by one
answer, and that nothing is sent by the server but answers.

**What may be added without a new version**, because whoever does not know it loses nothing:

- a field of a message, where passing it over leaves the request, or the answer, what it was;
- a kind of request: a server that does not know it answers `UNSUPPORTED`, and the session
  goes on;
- a value of an enumeration in a request, answered `UNSUPPORTED` the same way;
- a code of an error: a driver that does not know it reports an error of the server with its
  words (this driver gives the number of the code as well);
- a kind of answer, to a kind of request that is new with it.

**What takes a new version**: whatever a peer must not pass over. A field that changes what
an existing request means; a new kind of frame or a flag; anything the server would send
without being asked; a change of what is there. A request that uses such a thing says so with
`needs`, so that a server of before refuses it even from a client that did not look at the
version it was welcomed with.

**The numbers, and what is kept for later**:

| Where | Kept |
| --- | --- |
| `Hello` | fields 5 to 15 are the ways of logging in (5 is the password, whose own fields are the user, the password and the ticket); 16 to 19 are a cluster's (see "A cluster"); 20 and up are free |
| `Welcome` | fields 10 to 18 are a cluster's; 19 and up are free |
| `Request` | fields 1 to 9 are the request's own that cost one byte (1 the time, 2 the database, 3 `needs`, 4 and 5 a cluster's; 6 to 9 are free); 10 to 255 are the kinds of request; its own fields go on at 256 |
| `Response` | 1 to 255 are the kinds of answer (18 is the last given); from 256 on a number is the answer's own field, beside whatever kind it holds (256 to 259 are a cluster's) |
| `Error` | 3 to 7 and 9 are the details, 8 says what may be done again |
| The kinds of frame | 6 to 127 |
| The byte of the kind | the high bit says the message goes on; no other flag is defined |
| The codes | 1 to 29 are the public package's, 30 and up the server's (46 to 51 are said by a cluster alone); a number is never given a second meaning |

## A cluster

SyngoDB Scale speaks this protocol, version 1, with additions of the kinds the section above
allows without a new version. A Server sets none of them and passes all of them over; a driver
that does not know them speaks to the one node it was given, as to a Server. `syngo.proto`
marks each "a cluster".

| Where | Number | What |
| --- | --- | --- |
| `Hello` | 16 | the driver's entries for the cluster's own group, as a position; not set while the driver holds none |
| | 17 | the versions of the position's form the driver reads, a byte a version, never empty. Every driver that knows clusters sends it: it is how a node knows one |
| | 18, 19 | the cluster the driver holds to and its generation, 16 bytes each |
| `Welcome` | 10, 11 | the cluster's identifier and its generation, 16 bytes each: what tells two clusters, and two generations of one, apart |
| | 12 | this node's name |
| | 13 | the nodes, this one among them (for each its name, its first stated address, its site addresses under their site's name, "takes no new session"), and the revision of their list |
| | 14 | the entry of the cluster's own group as this node applied it, as a position |
| | 15 | labels that are ended, 16 bytes each |
| | 16 | the versions of the position's form this node reads |
| | 17 | "this node is draining" |
| | 18 | the generation's number, for people: what an error shows |
| `Request` | 4 | the client's position, with every request |
| | 5 | what will do for the answer to a read, as bits: 1 a stale answer (an answer that may be old; not the code `STALE`), 2 a partial answer |
| A kind of request | 11 | `Nodes`, answered by the kind of answer 18: the nodes and the revision of their list. A Server answers `UNSUPPORTED` |
| `Response` | 256 | entries for the driver to merge into its position |
| | 257 | the revision of the list of nodes, when it is not the one this session was last told |
| | 258 | "this node is draining" |
| | 259 | labels that are ended |
| `Error` | 8 | what may be done again: 1 this request, 2 the transaction's function from a new `Begin` |
| | 9 | the detail of `POSITION_LOST`: the entry that was lost, and its database |

| Code | A node says it when | A driver |
| --- | --- | --- |
| `NOT_FRESH` (46) | it cannot answer as freshly as was asked, or has not reached the client's position | goes to another node |
| `NO_MAJORITY` (47) | it reaches no majority of the members that count | goes to another node |
| `NOT_COMPLETE` (48) | the whole answer cannot be given, and a partial one was not asked for | reports it |
| `CLOCKS_DISAGREE` (49) | a write sets an expiry by a length while the clocks of a pair disagree | reports it |
| `POSITION_UNKNOWN` (50) | the client's position is one this node's record does not hold | reports it, and keeps its entries |
| `POSITION_LOST` (51) | an entry of the client's position was lost; nothing was done | lets its entry of that label go; shows the program the error, or, at a hello, logs in again without the entry |

What holds for all of it:

- **Below 256 a kind, from 256 the message's own**, in a `Request` and in a `Response`. The
  answer's own fields come beside any answer, an error and the refusal of a hello among them.
- **A position travels as bytes, in one form wherever it travels**, whole, also where it holds
  one entry: one byte of version (1); eight bytes, the time "entries were dropped up to" (zero
  while none was); one byte counting the entries of the cluster's own group, which come first;
  then the entries, forty bytes each: a label (16 bytes, compared whole and never read by a
  driver), a term, an index and a time (8 bytes each). Every number is big endian and has no
  sign. In a position "no time" is all bits set, and is the latest. Of two entries of one
  label the further has the later term, then the larger index. A position holds 255 entries at
  the most, and counts against the limits of a request.
- **What a driver does with its position.** For each label it keeps one entry, the further.
  An entry a node gave as the cluster's own group's stays one, and those are what a hello
  carries. It merges what each welcome and each answer gives, and sends the whole with every
  request. Past the number of entries it keeps, it drops the entry with the earliest time,
  never one of the cluster's own group, and raises "dropped up to" to that time. It lets an
  entry go when a node says so, and remembers nothing of the label. It needs no clock.
- **A driver holds to the cluster and the generation it first met.** Of a welcome of another
  it takes nothing: it ends that session and shows the program the error, naming both.
- **The version byte of a position is judged first, and a node answers in the highest version
  of the form both read.** A position in a version its reader does not read: a node answers
  `NOT_FRESH` and says the request may be sent again; a driver ends that session and goes
  elsewhere. Bytes that are no position: a node answers `PROTOCOL`, a driver ends that session
  and goes elsewhere.
- **A welcome never passes 65,536 bytes**, which is all a driver reads before it knows the
  limits of its session. Where the nodes would not fit, the revision of their list is sent
  without them, and the driver asks `Nodes`.
- **The revision of the list of nodes is the cluster's**: the same at every node that applied
  the same list, never zero, and a larger one is later. A driver keeps the list of the largest
  revision it was given.
- **A driver keeps the list by itself.** It asks `Nodes` when an answer tells it of a later
  list, and, while it sends nothing else, on one session at half the idle time its welcome
  states. `Nodes`, like `Ping`, is the session's own, also inside a transaction.
- **What may be done again (`Error`, field 8) is a permission**, set only on the error that
  answers a request, only where the moment or the node refused, never where the request
  itself was refused. A request that stands on its session (inside a transaction, on a cursor,
  in an upload) is sent again on that session only, never elsewhere. The function of a
  transaction is run again from a new `Begin`; this comes with `TX_EXPIRED` where a pen was
  lost or handed on. With it the transaction is over at the node and its session stands in
  none: a driver ends its own transaction there and sends nothing more of it, where a write
  that followed would be written alone. A value a driver does not know is none: it reports
  the error. A driver bounds how often it does again by itself.
- **After `NOT_FRESH` or `NO_MAJORITY` a driver sends again, at another node**, a request that
  only reads, whatever the error says of doing again, and anything else only as field 8
  allows. A hello refused so is made again at another node. A commit refused so did nothing
  and left its session in the transaction: a driver settles that session with a rollback, and
  may run the transaction's function again at another node.
- **A `Begin` refused while a pen is handed on is answered `BUSY` with its wait**, as a Server
  refuses what it has no room for: the driver waits and sends it again on the same session. A
  node says `BUSY` only where waiting at that node ends within a time it states.
- **"A partial answer will do" alone never brings a partial answer.** The release that brings
  partial answers brings the field by which a driver says it reads what is missing.
- **None of it carries `needs`.**

## How the messages are written

As Protocol Buffers writes them. This driver writes the fields in the order of their numbers;
a reader takes them in any order (the code Go generates writes the members of a "oneof" last).
This driver writes and reads them with code written by hand (package `wire`), which a test holds to the code generated
from `syngo.proto`: over messages made at random, what either writes the other reads as the same
message. A driver in another language can use whatever its Protocol Buffers library generates.

A field nobody knows is passed over however it is written, a group included, and so is a
field that is known and is written another way than its definition says: what the message
said before it stays. No message of version 1 is written with a group. A group is ended by
the mark of the number it was opened with, and ten thousand groups at the most lie inside
one: anything else is no message, as for the code Go generates from the definition, which
this reader was measured against. Three things nobody
writes are read differently by the two codes, and are not part of the promise: a number
that does not fit the bits of its field, a field that holds a message and comes twice, and a
kind of request nobody knows that follows one that is known in the same message.

## Settled in Phase 3

| Question | Answer |
| --- | --- |
| The encoder for the messages | written by hand. Measured: the messages of a read cost 0.26 µs against 1.49 with generated code, those of a query answered by 200 documents 23 µs against 72 |
| The size of a batch | about 256 KiB: a batch is closed by the document that takes it past that |
| The form of an address | `syngodbs://host[:port][/database]` with TLS and `syngodb://` without, as SyngoDB Server 6 had them, and `syngodb+unix:///path/to/socket[?database=name]` (on Windows `syngodb+unix:///C:/path/to/socket`). `?insecure=true` takes whatever certificate the server shows. An address never carries a user or a password |
| The database of a request | named by each request, where the first draft named it once, in `Hello` |
