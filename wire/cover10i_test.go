package wire

import (
	"bytes"
	"encoding/binary"
	"errors"
	"reflect"
	"testing"
)

// The tests of this file were written by a reader of the statements of this package that no
// test executed before the release of 7.0.0. Each executes such places and holds them to what
// the page of the protocol promises. Two of them show a defect and fail on the code as it stood
// when the reading was made: their comments say so.

// cover10IShape says which fields of a message hold a message of their own, and what those hold.
type cover10IShape map[int]cover10IShape

// cover10IRequestShape is the shape of a Request, and cover10IResponseShape that of a Response.
func cover10IRequestShape() cover10IShape {
	leaf := cover10IShape{}
	write := cover10IShape{3: leaf}
	cond := cover10IShape{}
	cond[6] = cond
	shape := cover10IShape{}
	for _, op := range Ops() {
		shape[int(op)] = leaf
	}
	shape[int(OpPut)] = cover10IShape{4: write}
	shape[int(OpPutBatch)] = cover10IShape{3: write}
	shape[int(OpPatch)] = cover10IShape{4: write}
	shape[int(OpModify)] = cover10IShape{6: write}
	shape[int(OpQuery)] = cover10IShape{2: cond, 3: {2: {2: leaf}}, 4: {1: leaf}}
	shape[int(OpEnsureIndex)] = cover10IShape{2: leaf}
	return shape
}

func cover10IResponseShape() cover10IShape {
	leaf := cover10IShape{}
	fail := cover10IShape{3: leaf, 4: leaf, 5: leaf, 6: leaf, 7: leaf}
	refusal := cover10IShape{2: fail}
	return cover10IShape{
		int(ResultError):      fail,
		int(ResultDone):       leaf,
		int(ResultDocument):   leaf,
		int(ResultStored):     leaf,
		int(ResultBatch):      {1: leaf},
		int(ResultIndexes):    {1: leaf},
		int(ResultNames):      leaf,
		int(ResultStats):      {1: {3: {1: leaf}}, 3: leaf, 4: leaf, 5: leaf, 6: leaf, 7: leaf},
		int(ResultUsers):      {1: leaf},
		int(ResultIdentities): {1: leaf},
		int(ResultStream):     leaf,
		int(ResultReport):     {5: refusal, 6: refusal},
		int(ResultKept):       {1: leaf},
		int(ResultDatabases):  {1: leaf},
	}
}

// cover10IStrange appends four fields nobody knows, one for each way a value is written.
func cover10IStrange(b []byte) []byte {
	b = appendVarint(appendTag(b, 1000, asVarint), 1<<40)
	b = binary.LittleEndian.AppendUint64(appendTag(b, 1001, asFixed64), 7)
	b = attackField(b, 1002, []byte("what a later version says"))
	return binary.LittleEndian.AppendUint32(appendTag(b, 1003, asFixed32), 7)
}

// cover10ISalted writes a message again with fields nobody knows before its first field and
// after each of its fields, at every depth the shape describes.
func cover10ISalted(msg []byte, shape cover10IShape) []byte {
	out := cover10IStrange(nil)
	d := decoder{b: msg}
	for {
		field, how, ok := d.next()
		if !ok {
			return out
		}
		switch how {
		case asVarint:
			out = appendVarint(appendTag(out, field, asVarint), d.varint())
		case asFixed64:
			out = binary.LittleEndian.AppendUint64(appendTag(out, field, asFixed64), d.fixed64(how))
		case asBytes:
			body := d.bytes(how)
			if in, ok := shape[field]; ok {
				body = cover10ISalted(body, in)
			}
			out = attackField(out, field, body)
		}
		out = cover10IStrange(out)
	}
}

// cover10ITwinned writes a message again with a twin beside each of its fields: the same number,
// written another way than the field is. The twin goes before the field, or after it.
func cover10ITwinned(msg []byte, shape cover10IShape, after bool) []byte {
	var out []byte
	d := decoder{b: msg}
	for {
		field, how, ok := d.next()
		if !ok {
			return out
		}
		var real, twin []byte
		switch how {
		case asVarint:
			real = appendVarint(appendTag(nil, field, asVarint), d.varint())
			twin = attackField(nil, field, []byte("x"))
		case asFixed64:
			real = binary.LittleEndian.AppendUint64(appendTag(nil, field, asFixed64), d.fixed64(how))
			twin = appendVarint(appendTag(nil, field, asVarint), 5)
		case asBytes:
			body := d.bytes(how)
			if in, ok := shape[field]; ok {
				body = cover10ITwinned(body, in, after)
			}
			real = attackField(nil, field, body)
			twin = appendVarint(appendTag(nil, field, asVarint), 5)
		}
		if after {
			out = append(append(out, real...), twin...)
		} else {
			out = append(append(out, twin...), real...)
		}
	}
}

// cover10IRequests is a request of every kind, each with everything it can hold.
func cover10IRequests() []Request {
	write := Write{Expiry: ExpiryAt, ExpireAt: Instant{Seconds: 1 << 33, Nanos: 5}, Meta: MetaSet, MetaJSON: []byte(`{"a":1}`)}
	var out []Request
	for _, op := range Ops() {
		m := Request{Timeout: 5000, Needs: 1, Database: "shop", Op: op}
		switch op {
		case OpGet:
			m.Get = Get{"orders", "a", true}
		case OpExists:
			m.Exists = Exists{"orders", "a"}
		case OpCount:
			m.Count = Count{"orders"}
		case OpPut:
			m.Put = Put{"orders", 2, []byte(`{"_id":"a"}`), write}
		case OpPutBatch:
			m.PutBatch = PutBatch{"orders", [][]byte{[]byte(`{}`), []byte(`{"n":1}`)}, write}
		case OpPatch:
			m.Patch = Patch{"orders", "a", []byte(`{"n":2}`), write}
		case OpModify:
			m.Modify = Modify{"orders", "a", []byte("stamp"), []byte(`{}`), []byte(`{"n":1}`), write}
		case OpDelete:
			m.Delete = Delete{"orders", "a"}
		case OpQuery:
			m.Query = Query{
				Collection: "orders",
				HasWhere:   true,
				Where: Cond{Op: 1, Negated: true, Conds: []Cond{
					{Op: 3, Field: "n", Values: [][]byte{[]byte("1"), []byte("2")}, Language: "en"},
					{Op: 2, Conds: []Cond{{Op: 3, Field: "m", Values: [][]byte{[]byte(`"x"`)}}}},
				}},
				HasOrder: true, Order: []Order{{"n", true, false}, {"", false, true}},
				HasLimit: true, Limit: 10,
				HasOffset: true, Offset: 3,
				After: "token", Answer: AnswerPage, PageSize: 50,
			}
		case OpNext, OpCloseCursor:
			m.Cursor = 77
		case OpBegin:
			m.ReadOnly, m.Again = true, true
		case OpEnsureIndex:
			m.EnsureIndex = EnsureIndex{"orders", Index{"by_n", []string{"n", "m"}, true}}
		case OpRebuildIndex, OpDropIndex:
			m.Named = IndexRef{"orders", "by_n"}
		case OpIndexes:
			m.Indexes = "orders"
		case OpDropCollection, OpEnsureDatabase, OpDropDatabase, OpRemoveUser, OpRemoveIdentity:
			m.Name = "name"
		case OpDatabases:
			m.Details = true
		case OpPutUser:
			m.PutUser = PutUser{"ann", 2, "secret"}
		case OpSetPassword:
			m.SetPassword = SetPassword{"old", "new"}
		case OpPutIdentity:
			m.PutIdentity = PutIdentity{"svc", 3, "sha256:00"}
		case OpRestore:
			m.Restore = Restore{"shop", "phrase"}
		case OpImport:
			m.Import = Import{"shop", true, true}
		case OpPart:
			m.Part = []byte("bytes")
		case OpEnd:
			m.Abandon = true
		case OpMeasure:
			m.Measure = "orders"
		case OpBringBack, OpDiscard:
			m.KeptID = 9
		}
		out = append(out, m)
	}
	// A query asked as a text, with its arguments, and with the limit of the text taken away.
	return append(out, Request{Database: "shop", Op: OpQuery, Query: Query{
		Collection: "orders",
		HasText:    true, Text: "n > :n and l in :l",
		Args:      []Arg{{"n", [][]byte{[]byte("1")}, false}, {"l", [][]byte{[]byte("1"), []byte("2")}, true}},
		Unlimited: true, Answer: AnswerIDs,
	}})
}

// cover10IResponses is an answer of every kind, each with everything it can hold.
func cover10IResponses() []Response {
	doc := Document{ID: "a", JSON: []byte(`{"_id":"a"}`), Revision: 3, Modified: 1700000000000000000, Expires: 1800000000000000000, Meta: []byte(`{"m":1}`), Stamp: []byte("stamp")}
	index := Index{"by_n", []string{"n", "m"}, true}
	duplicate := Error{Code: 7, Message: "why", Detail: DetailDuplicate, Duplicate: Duplicate{"orders", "by_n", "a"}}
	document := Error{Code: 8, Message: "why", Detail: DetailDocument, BadDocument: BadDocument{"bad", -1}}
	return []Response{
		{Result: ResultError, Error: duplicate},
		{Result: ResultError, Error: document},
		{Result: ResultError, Error: Error{Code: 9, Message: "why", Detail: DetailQuery, BadQuery: BadQuery{"bad", 2, 5, "n >"}}},
		{Result: ResultError, Error: Error{Code: 10, Message: "why", Detail: DetailConflict, Attempts: 4}},
		{Result: ResultError, Error: Error{Code: 11, Message: "why", Detail: DetailWait, WaitMS: 250}},
		{Result: ResultDone},
		{Result: ResultDocument, Document: doc},
		{Result: ResultFound, Found: true},
		{Result: ResultNumber, Number: 42},
		{Result: ResultStored, Stored: []string{"a", "b"}},
		{Result: ResultBatch, Batch: Batch{Documents: []Document{doc, doc}, IDs: []string{"a", "b"}, Cursor: 5, NextPage: "token"}},
		{Result: ResultText, Text: "plan"},
		{Result: ResultIndexes, Indexes: []Index{index, index}},
		{Result: ResultNames, Names: []string{"orders", "items"}},
		{Result: ResultStats, Stats: Stats{
			Collections:  []CollectionStats{{"orders", 10, []IndexStats{{index, true, true, true}}}},
			DiskBytes:    1 << 30,
			Cache:        CacheStats{1, 2, 3, 4, 5},
			Engine:       EngineStats{1, 2, 3, 4, 5},
			Commits:      CommitStats{1, 2, 3, 4, 5, 6},
			Transactions: TxStats{1, 2, 3, 4},
			Sorts:        SortStats{1, 2, 3, 4, 5},
		}},
		{Result: ResultUsers, Users: []User{{"ann", 3}}},
		{Result: ResultIdentities, Identities: []Identity{{"svc", 2, "sha256:00"}}},
		{Result: ResultStream, Stream: Stream{[]byte("part"), 8}},
		{Result: ResultReport, Report: Report{Lines: 10, Documents: 8, Indexes: 1, Refused: 2, Refusals: []Refusal{{3, document}}, Stopped: Refusal{7, duplicate}}},
		{Result: ResultKept, Kept: []KeptEntry{{1, "shop", 5, 6, 7, 8}}},
		{Result: ResultDatabases, Databases: []DatabaseEntry{{"shop", 5, 6}}},
	}
}

// The page promises that a field may be added to a message without a new version: whoever does
// not know it passes it over, and the request is what it was. So a request of every kind, with
// fields nobody knows at every depth and written in every way, is read as the same request.
func TestCover10IFieldsNobodyKnowsArePassedOverInEveryRequest(t *testing.T) {
	shape := cover10IRequestShape()
	for _, m := range cover10IRequests() {
		whole := m.Append(nil)
		var plain, salted Request
		if !plain.Decode(whole) || plain.Op != m.Op {
			t.Fatalf("the request %d as it is written is not read: the kind read is %d", m.Op, plain.Op)
		}
		if !salted.Decode(cover10ISalted(whole, shape)) {
			t.Errorf("the request %d is no request once it holds fields nobody knows", m.Op)
			continue
		}
		if !reflect.DeepEqual(&plain, &salted) {
			t.Errorf("the request %d is another request once it holds fields nobody knows:\n%+v\n%+v", m.Op, plain, salted)
		}
	}
}

// The same holds for what a server answers: a driver of this release reads the answer of a
// later server, whatever that server added to it. The figures of an index that is being built
// are among what is read.
func TestCover10IFieldsNobodyKnowsArePassedOverInEveryAnswer(t *testing.T) {
	shape := cover10IResponseShape()
	for i, m := range cover10IResponses() {
		for _, alias := range []bool{false, true} {
			whole := m.Append(nil)
			plain, salted := Response{AliasIDs: alias}, Response{AliasIDs: alias}
			if !plain.Decode(whole) || plain.Result != m.Result {
				t.Fatalf("answer %d as it is written is not read: the kind read is %d", i, plain.Result)
			}
			if m.Result == ResultStats {
				if x := plain.Stats.Collections[0].Indexes[0]; !x.Building || !x.Rebuilding || !x.Stale || x.Index.Name != "by_n" {
					t.Errorf("the state of an index is lost on the way: %+v", x)
				}
			}
			// At the top of an answer go two more: a field below 256 that is not a message, and a
			// kind of answer nobody knows that comes before the one that is known.
			strange := appendVarint(appendTag(nil, 100, asVarint), 1)
			strange = attackField(strange, 101, []byte("a kind of answer of later"))
			if !salted.Decode(append(strange, cover10ISalted(whole, shape)...)) {
				t.Errorf("answer %d (kind %d) is no answer once it holds fields nobody knows", i, m.Result)
				continue
			}
			if !reflect.DeepEqual(&plain, &salted) {
				t.Errorf("answer %d (kind %d) is another answer once it holds fields nobody knows:\n%+v\n%+v", i, m.Result, plain, salted)
			}
		}
	}
}

// A hello is read from whoever connects, before any login. Fields nobody knows are passed over
// there too, in the hello and in the password it carries, and they are not taken for a way of
// logging in. The welcome of a later server is read by a driver of this release.
func TestCover10IFieldsNobodyKnowsArePassedOverInHelloAndWelcome(t *testing.T) {
	hello := Hello{ProtocolMin: 1, ProtocolMax: 1, Driver: "driver", Program: "program", HasPassword: true, User: "ann", Password: "secret"}
	var plain, salted Hello
	whole := hello.Append(nil)
	if !plain.Decode(whole) || plain != hello {
		t.Fatalf("a hello is not read as it was written: %+v", plain)
	}
	if !salted.Decode(cover10ISalted(whole, cover10IShape{5: {}})) || salted != hello {
		t.Errorf("a hello with fields nobody knows is read as %+v", salted)
	}
	welcome := Welcome{Protocol: 1, ServerVersion: "7.0.0", Role: 2, MaxFrame: MaxFrame, MaxMessage: 16 << 20, IdleSeconds: 300, MaxCursors: 16, MaxRequest: 9 << 20}
	var read Welcome
	if !read.Decode(cover10ISalted(welcome.Append(nil), nil)) || !reflect.DeepEqual(read, welcome) {
		t.Errorf("a welcome with fields nobody knows is read as %+v", read)
	}
}

// A field that is known by its number and written another way than this package expects is a
// field nobody knows, as it is to the code generated from syngo.proto. When it comes before the
// field written the right way, every message is read as if it were not there.
func TestCover10IAFieldWrittenAnotherWayIsPassedOver(t *testing.T) {
	requests := cover10IRequestShape()
	for _, m := range cover10IRequests() {
		whole := m.Append(nil)
		var plain, twinned Request
		plain.Decode(whole)
		if !twinned.Decode(cover10ITwinned(whole, requests, false)) {
			t.Errorf("the request %d is no request once fields written another way come before its own", m.Op)
		} else if !reflect.DeepEqual(&plain, &twinned) {
			t.Errorf("the request %d is another request once fields written another way come before its own:\n%+v\n%+v", m.Op, plain, twinned)
		}
	}
	answers := cover10IResponseShape()
	for i, m := range cover10IResponses() {
		for _, alias := range []bool{false, true} {
			whole := m.Append(nil)
			plain, twinned := Response{AliasIDs: alias}, Response{AliasIDs: alias}
			plain.Decode(whole)
			if !twinned.Decode(cover10ITwinned(whole, answers, false)) {
				t.Errorf("answer %d (kind %d) is no answer once fields written another way come before its own", i, m.Result)
			} else if !reflect.DeepEqual(&plain, &twinned) {
				t.Errorf("answer %d (kind %d) is another answer once fields written another way come before its own:\n%+v\n%+v", i, m.Result, plain, twinned)
			}
		}
	}
	hello := Hello{ProtocolMin: 1, ProtocolMax: 1, Driver: "driver", Program: "program", HasPassword: true, User: "ann", Password: "secret"}
	var read Hello
	if !read.Decode(cover10ITwinned(hello.Append(nil), cover10IShape{5: {}}, false)) || read != hello {
		t.Errorf("a hello with fields written another way before its own is read as %+v", read)
	}
}

// THIS TEST SHOWS A DEFECT AND FAILS ON THE CODE AS IT STOOD.
//
// The decoder says of itself that it passes over a field written another way "as a field nobody
// knows: so does the generated code". Passing a field over leaves what was read before it. The
// decoder does pass it over, and then gives the field of the message the value of nothing: a
// number, a text or some bytes that were read rightly are lost when the same number comes again
// written another way. Among them is "needs", which is what makes a server of before refuse a
// request it would serve wrongly: with such a twin after it the request is served as one that
// needs nothing. The messages that hold a message, and the members of a "oneof", are guarded
// against this in the decoders themselves, and are right.
func TestCover10IAFieldWrittenAnotherWayLeavesWhatWasRead(t *testing.T) {
	m := Request{Timeout: 5000, Needs: 2, Database: "shop", Op: OpGet, Get: Get{"orders", "a", true}}
	whole := m.Append(nil)
	var plain, twinned Request
	if !plain.Decode(whole) || plain.Needs != 2 {
		t.Fatalf("the request is not read as it was written: %+v", plain)
	}
	if !twinned.Decode(cover10ITwinned(whole, cover10IRequestShape(), true)) {
		t.Fatal("the request is no request once fields written another way follow its own")
	}
	if twinned.Needs != plain.Needs {
		t.Errorf("the request needs version %d, and is read as one that needs %d", plain.Needs, twinned.Needs)
	}
	if twinned.Timeout != plain.Timeout || twinned.Database != plain.Database {
		t.Errorf("the time and the database of the request are read as %d and %q", twinned.Timeout, twinned.Database)
	}
	if twinned.Get != plain.Get {
		t.Errorf("what the request asks for is read as %+v where it is %+v", twinned.Get, plain.Get)
	}
}

// What is cut short, or written in a way that Protocol Buffers does not have, is no message:
// in a hello from whoever connects, in a request, and in an answer. None of it is "too large".
func TestCover10IAFieldCutShortIsNoMessage(t *testing.T) {
	base := (&Hello{ProtocolMin: 1, ProtocolMax: 1, Driver: "driver"}).Append(nil)
	with := func(tail ...byte) []byte { return append(bytes.Clone(base), tail...) }
	tag := func(field int, how byte) []byte { return appendTag(nil, field, how) }
	for name, msg := range map[string][]byte{
		"eight bytes of which seven came":        with(append(tag(1001, asFixed64), 1, 2, 3, 4, 5, 6, 7)...),
		"four bytes of which three came":         with(append(tag(1003, asFixed32), 1, 2, 3)...),
		"bytes longer than the message":          with(append(tag(1002, asBytes), 9, 'a', 'b', 'c')...),
		"bytes whose length is cut":              with(append(tag(1002, asBytes), 0x80)...),
		"a number that does not end":             with(append(tag(1000, asVarint), 0x80, 0x80)...),
		"the way of writing 3, which is a group": with(tag(1000, 3)...),
		"the way of writing 4, which ends one":   with(tag(1000, 4)...),
		"the way of writing 6":                   with(tag(1000, 6)...),
		"the way of writing 7":                   with(tag(1000, 7)...),
	} {
		var hello Hello
		if hello.Decode(msg) {
			t.Errorf("a hello that ends with %s is read as a hello", name)
		}
		// The same field inside a request that holds nothing this package reads.
		var request Request
		if request.Decode(attackField(nil, int(OpPing), msg[len(base):])) || request.Over {
			t.Errorf("a ping that holds %s is read as a request, or refused as too large (%v)", name, request.Over)
		}
	}
	// A time of a document is eight bytes: fewer are no answer.
	cut := attackField(nil, int(ResultDocument), append(attackField(nil, 1, []byte("a")), append(tag(4, asFixed64), 1, 2, 3)...))
	// An identifier that is not UTF-8 is no answer, whether the reader copies it or reads it
	// where it lies.
	wrong := attackField(nil, int(ResultDocument), attackField(nil, 1, []byte{0xff, 0xfe}))
	batch := attackField(nil, int(ResultBatch), attackField(nil, 1, attackField(nil, 1, []byte{0xc3})))
	for name, msg := range map[string][]byte{"a time cut short": cut, "an identifier that is no text": wrong, "such an identifier in a batch": batch} {
		for _, alias := range []bool{false, true} {
			answer := Response{AliasIDs: alias}
			if answer.Decode(msg) || answer.Over {
				t.Errorf("an answer with %s is read as an answer, or refused as too large (%v)", name, answer.Over)
			}
		}
	}
}

// Every list of a message is counted against the room of the message, and a message that
// describes more than its room is refused as too large, which is not "no message". The lists
// held here are the ones no test filled past their room: the values of an argument and of a
// condition and the fields of an index in a request, and in an answer the identifiers, the
// names, the indexes and the figures.
func TestCover10IEveryListOfAMessageIsHeldToItsRoom(t *testing.T) {
	// A room is counted in what its elements take on this machine. The smallest element of
	// these lists is a string, two words: so the room that is too small is one word for each
	// (800 bytes where a word is eight, 400 where it is four), and what is counted in a large
	// room is two words for each at the least.
	const word = 4 << (^uintptr(0) >> 63)
	const many, room = 100, 100 * word
	nothings := func(field int) []byte {
		var b []byte
		for i := 0; i < many; i++ {
			b = append(appendTag(b, field, asBytes), 0)
		}
		return b
	}
	entry := attackField(attackField(nil, 1, []byte("n")), 2, nothings(1))
	text := attackField(attackField(nil, 1, []byte("n in :n")), 2, entry)
	for name, msg := range map[string][]byte{
		"the values of an argument": attackField(nil, int(OpQuery), attackField(nil, 3, text)),
		"the values of a condition": attackField(nil, int(OpQuery), attackField(nil, 2, nothings(4))),
		"the fields of an index":    attackField(nil, int(OpEnsureIndex), attackField(nil, 2, nothings(2))),
	} {
		small := Request{Room: room}
		if small.Decode(msg) || !small.Over || small.Used > room {
			t.Errorf("%s, %d of them in a room of %d bytes: read, or not refused as too large (over %v, used %d)", name, many, room, small.Over, small.Used)
		}
		large := Request{Room: 1 << 20}
		if !large.Decode(msg) || large.Over || large.Used < many*2*word {
			t.Errorf("%s, %d of them in a large room: not read, or not counted (over %v, used %d)", name, many, large.Over, large.Used)
		}
	}
	for name, msg := range map[string][]byte{
		"the identifiers of a batch":   attackField(nil, int(ResultBatch), nothings(2)),
		"the identifiers of a write":   attackField(nil, int(ResultStored), nothings(1)),
		"the names":                    attackField(nil, int(ResultNames), nothings(1)),
		"the indexes":                  attackField(nil, int(ResultIndexes), nothings(1)),
		"the collections of the stats": attackField(nil, int(ResultStats), nothings(1)),
		"the indexes of a collection":  attackField(nil, int(ResultStats), attackField(nil, 1, nothings(3))),
	} {
		small := Response{Room: room}
		if small.Decode(msg) || !small.Over {
			t.Errorf("%s, %d of them in a room of %d bytes: read, or not refused as too large (over %v)", name, many, room, small.Over)
		}
		var large Response
		if !large.Decode(msg) || large.Over {
			t.Errorf("%s, %d of them in the room an answer has: not read (over %v)", name, many, large.Over)
		}
	}
}

// A message that was announced and refused passes unread, and its frames are held to what
// frames are held to: one that says it holds more than a frame ever may is no frame, and is
// not waited for. The reader then stands in the middle of a message, and says so.
func TestCover10IAMessageThatPassesHoldsNoFrameLargerThanAny(t *testing.T) {
	oversized := frame(KindRequest|more, 1, nil)
	binary.BigEndian.PutUint32(oversized, MaxFrame+1)
	reader := NewReader(bytes.NewReader(append(announced(KindRequest, 1, 3<<20), oversized...)))
	reader.Limits(MaxFrame, 8<<20)
	asked := 0
	reader.Announce = func(length int) error {
		asked = length
		return ErrRefused
	}
	_, _, payload, err := reader.Next()
	if !errors.Is(err, ErrFrame) || payload != nil {
		t.Errorf("a frame of more than %d bytes in a message that passes: %d bytes and %v, where %v is expected", MaxFrame, len(payload), err, ErrFrame)
	}
	if asked != 3<<20 {
		t.Errorf("the reader asked for %d bytes, where %d were announced", asked, 3<<20)
	}
	if !reader.Midway() {
		t.Error("the reader does not say that it stands in the middle of a message")
	}
}

// A write may say that its document never expires and that it has no metadata, which is another
// thing than saying nothing: both travel, in every request that writes. Of the members of a
// "oneof" the last one read is the one that stays, and nothing is left of the one before.
func TestCover10IAWriteThatNeverExpiresTravels(t *testing.T) {
	want := Write{Expiry: ExpiryNever, Meta: MetaNone}
	options := func(m *Request) *Write {
		switch m.Op {
		case OpPut:
			return &m.Put.Options
		case OpPutBatch:
			return &m.PutBatch.Options
		case OpPatch:
			return &m.Patch.Options
		}
		return &m.Modify.Options
	}
	for _, op := range []Op{OpPut, OpPutBatch, OpPatch, OpModify} {
		m := Request{Database: "shop", Op: op}
		*options(&m) = want
		var read Request
		if !read.Decode(m.Append(nil)) || read.Op != op {
			t.Fatalf("the request %d is not read", op)
		}
		if got := *options(&read); !reflect.DeepEqual(got, want) {
			t.Errorf("the request %d: the options %+v are read as %+v", op, want, got)
		}
	}
	never := append(appendTag(nil, 1, asVarint), 1)
	in := appendVarint(appendTag(nil, 2, asVarint), 5000)
	at := attackField(nil, 3, appendVarint(appendTag(nil, 1, asVarint), 99))
	none := append(appendTag(nil, 4, asVarint), 1)
	meta := attackField(nil, 5, []byte(`{"a":1}`))
	for name, c := range map[string]struct {
		body []byte
		want Write
	}{
		"in a time, then never":    {append(bytes.Clone(in), never...), Write{Expiry: ExpiryNever}},
		"at a time, then never":    {append(bytes.Clone(at), never...), Write{Expiry: ExpiryNever}},
		"never, then in a time":    {append(bytes.Clone(never), in...), Write{Expiry: ExpiryIn, ExpireIn: 5000}},
		"never, then at a time":    {append(bytes.Clone(never), at...), Write{Expiry: ExpiryAt, ExpireAt: Instant{Seconds: 99}}},
		"metadata, then none":      {append(bytes.Clone(meta), none...), Write{Meta: MetaNone}},
		"no metadata, then some":   {append(bytes.Clone(none), meta...), Write{Meta: MetaSet, MetaJSON: []byte(`{"a":1}`)}},
		"never and no metadata":    {append(bytes.Clone(never), none...), want},
		"nothing stated":           {nil, Write{}},
		"never said with a no":     {append(appendTag(nil, 1, asVarint), 0), Write{}},
		"no metadata, with a no":   {append(appendTag(nil, 4, asVarint), 0), Write{}},
		"in a time, then not ever": {append(bytes.Clone(in), append(appendTag(nil, 1, asVarint), 0)...), Write{}},
		// A member written another way is a field nobody knows, and states nothing: neither
		// alone, nor after a member that was read.
		"three members written as texts": {attackField(attackField(attackField(nil, 1, []byte("x")), 2, []byte("x")), 4, []byte("x")), Write{}},
		"in a time, then members written as texts": {
			attackField(attackField(attackField(append(bytes.Clone(in), none...), 1, []byte("x")), 2, []byte("x")), 4, []byte("x")),
			Write{Expiry: ExpiryIn, ExpireIn: 5000, Meta: MetaNone},
		},
	} {
		var read Request
		if !read.Decode(attackField(nil, int(OpPut), attackField(nil, 4, c.body))) {
			t.Errorf("%s: no request", name)
		} else if !reflect.DeepEqual(read.Put.Options, c.want) {
			t.Errorf("%s: read as %+v, where %+v is expected", name, read.Put.Options, c.want)
		}
	}
}

// A kind of request, or of answer, that this package does not know is a message all the same,
// and is told apart by the kind zero: the server answers UNSUPPORTED and the session goes on.
// The kind that is read is the last one of the message, as of every "oneof": a request whose
// last kind nobody knows is not served as the one before it.
func TestCover10IAKindNobodyKnowsIsAMessageOfNoKind(t *testing.T) {
	var request Request
	nothing := (&Request{Timeout: 5, Database: "shop"}).Append(nil)
	if !request.Decode(nothing) || request.Op != 0 || request.Database != "shop" || request.Timeout != 5 {
		t.Errorf("a request of no kind is read as the kind %d of %q", request.Op, request.Database)
	}
	if !request.Decode(attackField(bytes.Clone(nothing), 99, []byte("whatever it holds"))) || request.Op != 0 {
		t.Errorf("a request of a kind nobody knows is read as the kind %d", request.Op)
	}
	get := (&Request{Database: "shop", Op: OpGet, Get: Get{"orders", "a", false}}).Append(nil)
	if !request.Decode(attackField(bytes.Clone(get), 99, nil)) || request.Op != 0 {
		t.Errorf("a request whose last kind nobody knows is read as the kind %d", request.Op)
	}
	if !request.Decode(append(attackField(nil, 99, nil), get...)) || request.Op != OpGet || request.Get.ID != "a" {
		t.Errorf("a request whose last kind is known is read as the kind %d", request.Op)
	}
	// A kind written as a number is no kind: kinds are messages.
	if !request.Decode(appendVarint(appendTag(nil, int(OpGet), asVarint), 1)) || request.Op != 0 {
		t.Errorf("a kind that is written as a number is read as the kind %d", request.Op)
	}
	var answer Response
	if out := (&Response{}).Append(nil); len(out) != 0 || !answer.Decode(out) || answer.Result != 0 {
		t.Errorf("an answer of no kind is written in %d bytes and read as the kind %d", len(out), answer.Result)
	}
	if !answer.Decode(attackField(nil, 99, []byte("whatever it holds"))) || answer.Result != 0 || answer.Over {
		t.Errorf("an answer of a kind nobody knows is read as the kind %d", answer.Result)
	}
}

// THIS TEST SHOWS A DEFECT AND FAILS ON THE CODE AS IT STOOD.
//
// Secret says whether a request carries a password or a passphrase, and the server wipes the
// request and the message it lay in when it does. It answers by the kind of the request alone.
// A message may hold two kinds, of which the last is the one that is read: a password that came
// in the first is decoded into the request, and Secret says there is none. The server then
// keeps the password, in the request of the session and in the memory the message lay in, until
// another request takes their place.
func TestCover10IARequestThatHoldsAPasswordSaysSo(t *testing.T) {
	secret := []byte("the password of ann")
	for name, first := range map[string][]byte{
		"a user":         attackField(nil, int(OpPutUser), attackField(attackField(nil, 1, []byte("ann")), 3, secret)),
		"a new password": attackField(nil, int(OpSetPassword), attackField(attackField(nil, 1, secret), 2, secret)),
		"a restore":      attackField(nil, int(OpRestore), attackField(attackField(nil, 1, []byte("shop")), 2, secret)),
	} {
		var m Request
		if !m.Decode(attackField(first, int(OpPing), nil)) || m.Op != OpPing {
			t.Fatalf("%s, then a ping: read as the kind %d", name, m.Op)
		}
		held := m.PutUser.Password + m.SetPassword.Old + m.SetPassword.New + m.Restore.Passphrase
		if held != "" && !m.Secret() {
			t.Errorf("%s, then a ping, in one message: the request holds %q and says it holds no secret", name, held)
		}
	}
}
