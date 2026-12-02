package wire

import (
	"bytes"
	"encoding/binary"
	"errors"
	"testing"
)

// The last reading before the release, scope P: the mends of the wire protocol. Each test
// states a rule the page of the protocol or this package states, and fails when the code does
// not keep it.

// attack10pIn writes a field that holds a message, or bytes.
func attack10pIn(b []byte, field int, body []byte) []byte { return setBytes(b, field, body) }

// attack10pOther writes a field another way than any field of version 1 below is defined: as
// four bytes when wrong is asFixed32, as a number when it is asVarint, as bytes when asBytes.
func attack10pOther(b []byte, field int, wrong byte) []byte {
	b = appendTag(b, field, wrong)
	switch wrong {
	case asFixed32:
		return append(b, 0, 0, 0, 0)
	case asFixed64:
		return append(b, 0, 0, 0, 0, 0, 0, 0, 0)
	case asBytes:
		return append(b, 0)
	}
	return append(b, 0)
}

// The rule (protocol.md, "How the messages are written"): "a field that is known and is written
// another way than its definition says" is passed over, and "what the message said before it
// stays". The notes of Phase 10 say the guard was put "at every field". The fields of an order
// of a query and of an argument of a text are fields that are known: an order that says
// "descending" and then carries the same field written another way is still descending.
func TestAttack10PAFieldWrittenAnotherWayLeavesTheOrderAndTheArgumentsOfAQuery(t *testing.T) {
	// order by age, descending: then the fields 1 and 2 once more, written another way.
	order := setBool(setString(nil, 1, "age"), 2, true)
	order = attack10pOther(order, 1, asVarint)
	order = attack10pOther(order, 2, asFixed32)
	query := setString(nil, 1, "things")
	query = attack10pIn(query, 4, attack10pIn(nil, 1, order))
	var req Request
	if !req.Decode(attack10pIn(nil, int(OpQuery), query)) {
		t.Fatal("a query whose order carries a field written another way is no request")
	}
	if len(req.Query.Order) != 1 {
		t.Fatalf("the query has %d orders, of one", len(req.Query.Order))
	}
	if got, want := req.Query.Order[0], (Order{Field: "age", Descending: true}); got != want {
		t.Errorf("the order was %+v before the field written another way, and is %+v after it", want, got)
	}

	// An order by relevance: the field 3 once more, as bytes.
	order = attack10pOther(setBool(nil, 3, true), 3, asBytes)
	query = attack10pIn(setString(nil, 1, "things"), 4, attack10pIn(nil, 1, order))
	if !req.Decode(attack10pIn(nil, int(OpQuery), query)) {
		t.Fatal("a query whose order carries a field written another way is no request")
	}
	if len(req.Query.Order) != 1 || !req.Query.Order[0].Relevance {
		t.Errorf("an order by relevance is %+v after its field came once more written another way", req.Query.Order)
	}

	// A text with one argument, a list: the name of the argument once more as a number, and
	// "it is a list" once more as four bytes.
	value := setBool(setBytes(nil, 1, []byte(`1`)), 2, true)
	value = attack10pOther(value, 2, asFixed32)
	entry := attack10pIn(setString(nil, 1, "ages"), 2, value)
	entry = attack10pOther(entry, 1, asVarint)
	text := attack10pIn(setString(nil, 1, "select * from things where age in $ages"), 2, entry)
	query = attack10pIn(setString(nil, 1, "things"), 3, text)
	if !req.Decode(attack10pIn(nil, int(OpQuery), query)) {
		t.Fatal("a query whose argument carries a field written another way is no request")
	}
	if len(req.Query.Args) != 1 {
		t.Fatalf("the query has %d arguments, of one", len(req.Query.Args))
	}
	if arg := req.Query.Args[0]; arg.Name != "ages" || !arg.List || len(arg.Values) != 1 {
		t.Errorf("the argument was the list \"ages\" of one value, and is %q, a list: %v, of %d values", arg.Name, arg.List, len(arg.Values))
	}
}

// The same rule, for what a driver reads: the answers of Stats, Users, Identities, Kept and
// Databases hold fields that are known, and each keeps what it said before the same field came
// once more written another way.
func TestAttack10PAFieldWrittenAnotherWayLeavesTheListsOfAnAnswer(t *testing.T) {
	var resp Response

	// The figures: an index that is being built, rebuilt and stale, and a cache with 5 hits.
	index := attack10pIn(nil, 1, setString(nil, 1, "by_age"))
	index = setBool(setBool(setBool(index, 2, true), 3, true), 4, true)
	for field := 2; field <= 4; field++ {
		index = attack10pOther(index, field, asFixed32)
	}
	collection := attack10pIn(setString(nil, 1, "things"), 3, index)
	cache := attack10pOther(setUint(nil, 3, 5), 3, asFixed32)
	stats := attack10pIn(attack10pIn(nil, 1, collection), 3, cache)
	if !resp.Decode(attack10pIn(nil, int(ResultStats), stats)) {
		t.Fatal("figures with a field written another way are no answer")
	}
	if len(resp.Stats.Collections) != 1 || len(resp.Stats.Collections[0].Indexes) != 1 {
		t.Fatalf("the figures hold %+v, of one collection with one index", resp.Stats.Collections)
	}
	if x := resp.Stats.Collections[0].Indexes[0]; !x.Building || !x.Rebuilding || !x.Stale {
		t.Errorf("the index was being built, rebuilt and stale, and is now building: %v, rebuilding: %v, stale: %v", x.Building, x.Rebuilding, x.Stale)
	}
	if resp.Stats.Cache.Hits != 5 {
		t.Errorf("the cache had 5 hits before the field written another way, and has %d after it", resp.Stats.Cache.Hits)
	}

	// A user: an administrator named ann.
	user := setUint(setString(nil, 1, "ann"), 2, 3)
	user = attack10pOther(attack10pOther(user, 1, asVarint), 2, asBytes)
	if !resp.Decode(attack10pIn(nil, int(ResultUsers), attack10pIn(nil, 1, user))) {
		t.Fatal("a list of users with a field written another way is no answer")
	}
	if len(resp.Users) != 1 || resp.Users[0] != (User{Name: "ann", Role: 3}) {
		t.Errorf("the user was ann with the role 3, and is %+v", resp.Users)
	}

	// An identity.
	identity := setString(setUint(setString(nil, 1, "robot"), 2, 2), 3, "sha256:00")
	identity = attack10pOther(attack10pOther(attack10pOther(identity, 1, asVarint), 2, asBytes), 3, asVarint)
	if !resp.Decode(attack10pIn(nil, int(ResultIdentities), attack10pIn(nil, 1, identity))) {
		t.Fatal("a list of identities with a field written another way is no answer")
	}
	if len(resp.Identities) != 1 || resp.Identities[0] != (Identity{Name: "robot", Role: 2, Fingerprint: "sha256:00"}) {
		t.Errorf("the identity was robot with the role 2 and a fingerprint, and is %+v", resp.Identities)
	}

	// What is kept of a database that was replaced.
	kept := setString(setUint(nil, 1, 7), 2, "data")
	for field := 3; field <= 5; field++ {
		kept = append(appendTag(kept, field, asFixed64), 9, 0, 0, 0, 0, 0, 0, 0)
	}
	kept = setUint(kept, 6, 4096)
	kept = attack10pOther(attack10pOther(kept, 1, asBytes), 2, asVarint)
	for field := 3; field <= 5; field++ {
		kept = attack10pOther(kept, field, asVarint)
	}
	kept = attack10pOther(kept, 6, asBytes)
	if !resp.Decode(attack10pIn(nil, int(ResultKept), attack10pIn(nil, 1, kept))) {
		t.Fatal("a list of what is kept with a field written another way is no answer")
	}
	if want := (KeptEntry{ID: 7, Name: "data", Created: 9, At: 9, Until: 9, Bytes: 4096}); len(resp.Kept) != 1 || resp.Kept[0] != want {
		t.Errorf("what is kept was %+v, and is %+v", want, resp.Kept)
	}

	// A database with its details.
	database := setString(nil, 1, "data")
	database = append(appendTag(database, 2, asFixed64), 9, 0, 0, 0, 0, 0, 0, 0)
	database = setUint(database, 3, 4096)
	database = attack10pOther(attack10pOther(attack10pOther(database, 1, asVarint), 2, asVarint), 3, asBytes)
	if !resp.Decode(attack10pIn(nil, int(ResultDatabases), attack10pIn(nil, 1, database))) {
		t.Fatal("a list of databases with a field written another way is no answer")
	}
	if want := (DatabaseEntry{Name: "data", Created: 9, Bytes: 4096}); len(resp.Databases) != 1 || resp.Databases[0] != want {
		t.Errorf("the database was %+v, and is %+v", want, resp.Databases)
	}
}

// The rule (the comment of NeedsOf, and protocol.md, "Requests": a server refuses a request it
// cannot read at all "as far as it can read what the request needs"): what a request said it
// needs before the point where it can no longer be read is what it needs. A request that says
// it needs version 2, and whose bytes after that are cut in the middle of a field 3, needs
// version 2 still: a reader of version 1 answers UNSUPPORTED by it, and keeps the session.
func TestAttack10PWhatARequestNeedsStaysWhenWhatFollowsIsCutShort(t *testing.T) {
	said := setUint(nil, 3, 2)
	if got := NeedsOf(said); got != 2 {
		t.Fatalf("a request that needs version 2 is read as one that needs %d", got)
	}
	// The tag of field 3 written as a number, and a number that never ends.
	cut := append(appendTag(append([]byte(nil), said...), 3, asVarint), 0x80)
	if got := NeedsOf(cut); got != 2 {
		t.Errorf("a request that needs version 2, cut short after it, is read as one that needs %d", got)
	}
	// Bytes that are no field at all leave it as well: this is the case the code is written for.
	if got := NeedsOf(append(append([]byte(nil), said...), 0x07)); got != 2 {
		t.Errorf("a request that needs version 2, with what is no field after it, is read as one that needs %d", got)
	}
}

// The rule (the words of Reader.Next: "ErrTooLarge comes with the kind and the number of the
// message that is too large", so that its reader can say why before it closes; and
// protocol.md, "Frames": the number of the hello "is carried by its answer"). A message that is
// announced within the bound, and one of whose frames is then larger than a frame may be, is
// too large like any other: the error comes with its kind and its number.
func TestAttack10PAMessageTooLargeIsToldWithItsNumberWhereverItIsFound(t *testing.T) {
	frame := func(b []byte, size int, more bool, payload []byte) []byte {
		var h [HeaderSize]byte
		binary.BigEndian.PutUint32(h[:], uint32(size))
		h[4] = KindHello
		if more {
			h[4] |= 0x80
		}
		binary.BigEndian.PutUint64(h[5:], 7)
		return append(append(b, h[:]...), payload...)
	}
	// Announced as 40,000 bytes, which a hello may be; then a frame that says it holds 70,000,
	// more than a frame holds before the login and less than any frame may hold.
	stream := frame(nil, AnnounceSize, true, binary.BigEndian.AppendUint64(nil, 40000))
	stream = frame(stream, 70000, false, make([]byte, 70000))
	kind, number, _, err := NewReader(bytes.NewReader(stream)).Next()
	if !errors.Is(err, ErrTooLarge) {
		t.Fatalf("a frame larger than a frame may be, in the middle of a message: %v", err)
	}
	if kind != KindHello || number != 7 {
		t.Errorf("the hello numbered 7 is too large, and the error comes with the kind %d and the number %d: its answer goes out under another number than its own", kind, number)
	}
	// The same frame as the whole of the message comes with both: this is what the mend built.
	kind, number, _, err = NewReader(bytes.NewReader(frame(nil, 70000, false, make([]byte, 70000)))).Next()
	if !errors.Is(err, ErrTooLarge) || kind != KindHello || number != 7 {
		t.Errorf("a hello in one frame that is too large: kind %d, number %d, %v", kind, number, err)
	}
}

// The rule (protocol.md, "Requests"): a server refuses a request by what it says it needs,
// read or not. For every request that can be read, what NeedsOf reads is what Decode reads: a
// request is neither served that says it must not be, nor refused when version 1 serves it.
func TestAttack10PNeedsOfReadsWhatDecodeReads(t *testing.T) {
	ping := attack10pIn(nil, int(OpPing), nil)
	group := func(b []byte, field int, inside []byte) []byte {
		return appendTag(append(appendTag(b, field, asGroup), inside...), field, asGroupEnd)
	}
	for name, message := range map[string][]byte{
		"twice, the higher first":           append(setUint(setUint(nil, 3, 2), 3, 1), ping...),
		"twice, the higher last":            append(setUint(setUint(nil, 3, 1), 3, 2), ping...),
		"after the kind":                    setUint(append([]byte(nil), ping...), 3, 2),
		"then once more as four bytes":      append(attack10pOther(setUint(nil, 3, 2), 3, asFixed32), ping...),
		"then once more as bytes":           append(attack10pOther(setUint(nil, 3, 2), 3, asBytes), ping...),
		"as bytes only":                     append(attack10pIn(nil, 3, []byte{2}), ping...),
		"inside the kind only":              attack10pIn(nil, int(OpPing), setUint(nil, 3, 2)),
		"inside a field nobody knows":       append(attack10pIn(nil, 300, setUint(nil, 3, 2)), ping...),
		"inside a group nobody knows":       append(group(nil, 300, setUint(nil, 3, 2)), ping...),
		"inside a group written as field 3": append(group(nil, 3, setUint(nil, 3, 2)), ping...),
		"with more bits than the field has": append(setUint(nil, 3, 1<<32+1), ping...),
		"as nothing":                        append(setUint(nil, 3, 0), ping...),
	} {
		var req Request
		if !req.Decode(message) {
			t.Errorf("needs %s: no request", name)
			continue
		}
		if got := NeedsOf(message); got != req.Needs {
			t.Errorf("needs %s: the request is read as one that needs %d, and NeedsOf says %d", name, req.Needs, got)
		}
	}
}
