package wire

import (
	"bytes"
	"reflect"
	"testing"
)

// clusterPosition is a position of n entries, the first of the cluster's own group: the
// version, "dropped up to", the count, then forty bytes an entry.
func clusterPosition(n int) []byte {
	p := append([]byte{1}, make([]byte, 8)...)
	p = append(p, 1)
	for i := 0; i < 40*n; i++ {
		p = append(p, byte(i+1))
	}
	return p
}

// What a cluster adds to the messages (syngo.proto, "A cluster") is written and read back as
// itself: the hello of a driver that knows clusters, the welcome of a node, the request with
// the client's position and what will do, the answer with what a node says beside it, and the
// error with what may be done again and with the position that was lost.
func TestWhatAClusterAddsIsReadAsItWasWritten(t *testing.T) {
	hello := Hello{ProtocolMin: 1, ProtocolMax: 1, Driver: "driver", HasPassword: true, User: "ann", Password: "secret",
		Position: string(clusterPosition(1)), Versions: "\x01\x02", Cluster: "0123456789abcdef", Generation: "a generation 001"}
	var readHello Hello
	if !readHello.Decode(hello.Append(nil)) || readHello != hello {
		t.Errorf("a hello is read as %+v", readHello)
	}
	if readHello.OtherLogin {
		t.Error("what a driver of clusters says in its hello is taken for a way of logging in")
	}

	nodes := NodeList{Revision: 12, Nodes: []Node{
		{Name: "one", Address: "one.example:31415", Sites: []Site{{Name: "hall", Addresses: []string{"10.0.0.1", "[fd00::1]:31415"}}}},
		{Name: "two", Address: "two.example", NoSessions: true},
		{Name: "three", Address: "192.0.2.3", Sites: []Site{{Name: "hall"}, {Name: "yard", Addresses: []string{"10.1.0.3"}}}},
	}}
	welcome := Welcome{Protocol: 1, ServerVersion: "7.0.0", Role: RoleWrite, MaxFrame: MaxFrame, MaxMessage: 16 << 20,
		Cluster: []byte("0123456789abcdef"), Generation: []byte("a generation 001"), GenerationNumber: 3, NodeName: "two", Nodes: nodes, Position: clusterPosition(1),
		Ended: [][]byte{[]byte("an ended label 1"), []byte("an ended label 2")}, Versions: []byte{1}, Draining: true}
	var readWelcome Welcome
	if !readWelcome.Decode(welcome.Append(nil)) || !reflect.DeepEqual(readWelcome, welcome) {
		t.Errorf("a welcome is read as %+v", readWelcome)
	}
	// A number without nodes: the list did not fit, and the driver asks Nodes.
	short := Welcome{Protocol: 1, Cluster: welcome.Cluster, Nodes: NodeList{Revision: 12}}
	if !readWelcome.Decode(short.Append(nil)) || readWelcome.Nodes.Revision != 12 || len(readWelcome.Nodes.Nodes) != 0 {
		t.Errorf("a welcome with the number of a list and no list is read as %+v", readWelcome.Nodes)
	}

	request := Request{Database: "data", Position: clusterPosition(3), WillDo: WillDoStale | WillDoPartial, Op: OpGet, Get: Get{Collection: "things", ID: "one"}}
	var readRequest Request
	if !readRequest.Decode(request.Append(nil)) || !bytes.Equal(readRequest.Position, request.Position) || readRequest.WillDo != request.WillDo ||
		readRequest.Op != OpGet || readRequest.Get != request.Get {
		t.Errorf("a request is read as %+v", readRequest)
	}
	// A request read after it holds nothing of the one before.
	if !readRequest.Decode((&Request{Op: OpPing}).Append(nil)) || readRequest.Position != nil || readRequest.WillDo != 0 {
		t.Errorf("a request read after one of a cluster's keeps its position (%d bytes) or what will do (%d)", len(readRequest.Position), readRequest.WillDo)
	}
	asked := Request{Op: OpNodes}
	if !readRequest.Decode(asked.Append(nil)) || readRequest.Op != OpNodes {
		t.Errorf("Nodes is read as the request %d", readRequest.Op)
	}
	if !asked.Answers(ResultNodes) || asked.Answers(ResultDone) {
		t.Error("Nodes is not answered by the nodes alone")
	}
	for _, op := range Ops() {
		if op != OpNodes && (&Request{Op: op}).Answers(ResultNodes) {
			t.Errorf("the request %d is answered by the nodes", op)
		}
	}

	for _, result := range []Response{
		{Result: ResultNodes, Nodes: nodes},
		{Result: ResultStored, Stored: []string{"one"}, Position: clusterPosition(1)},
		{Result: ResultDone, NodesRevision: 13, Draining: true, Ended: [][]byte{[]byte("an ended label 1")}},
		{Result: ResultError, Error: Error{Code: CodeNotFresh, Message: "not fresh", Again: AgainRequest}, Draining: true},
		{Result: ResultError, Error: Error{Code: CodeTxExpired, Message: "the pen was lost", Again: AgainFunction}},
		{Result: ResultError, Error: Error{Code: CodeNoMajority, Message: "no majority", Detail: DetailWait, WaitMS: 200, Again: AgainRequest}},
		{Result: ResultError, Error: Error{Code: CodePositionLost, Message: "lost", Detail: DetailLost, Lost: LostPosition{Position: clusterPosition(1), Database: "data"}}, Position: clusterPosition(1)},
	} {
		var read Response
		if !read.Decode(result.Append(nil)) || !reflect.DeepEqual(read, result) {
			t.Errorf("the answer %+v\nis read as %+v", result, read)
		}
	}
	// An answer read after it holds nothing of what the one before said beside.
	read := Response{}
	_ = read.Decode((&Response{Result: ResultDone, Position: clusterPosition(1), NodesRevision: 4, Draining: true, Ended: [][]byte{[]byte("an ended label 1")}}).Append(nil))
	if !read.Decode((&Response{Result: ResultDone}).Append(nil)) || read.Position != nil || read.NodesRevision != 0 || read.Draining || read.Ended != nil {
		t.Errorf("an answer read after one of a node's keeps what that one said beside: %+v", read)
	}
}

// An answer of a Server is, byte for byte, what it was before a cluster added anything: what a
// node says beside an answer is written only where there is something to say.
func TestAnAnswerThatSaysNothingBesideIsTheAnswerOfBefore(t *testing.T) {
	done := (&Response{Result: ResultDone}).Append(nil)
	if !bytes.Equal(done, []byte{2<<3 | asBytes, 0}) {
		t.Errorf("an answer that is done is written %x", done)
	}
	failed := (&Response{Result: ResultError, Error: Error{Code: CodeNotFound, Message: "none"}}).Append(nil)
	if want := append([]byte{1<<3 | asBytes, 8, 1 << 3, byte(CodeNotFound), 2<<3 | asBytes, 4}, "none"...); !bytes.Equal(failed, want) {
		t.Errorf("an error that says nothing of doing again is written %x", failed)
	}
	if got := (&Request{Op: OpPing}).Append(nil); !bytes.Equal(got, []byte{10<<3 | asBytes, 0}) {
		t.Errorf("a ping is written %x", got)
	}
	if got := (&Welcome{Protocol: 1}).Append(nil); !bytes.Equal(got, []byte{1 << 3, 1}) {
		t.Errorf("a welcome that says nothing of a cluster is written %x", got)
	}
	if got := (&Hello{ProtocolMin: 1, ProtocolMax: 1}).Append(nil); !bytes.Equal(got, []byte{1 << 3, 1, 2 << 3, 1}) {
		t.Errorf("a hello that says nothing of a cluster is written %x", got)
	}
}

// What a node says beside an answer goes beside a batch written a document at a time as it
// goes beside any answer: appended to the message EndBatch returns.
func TestWhatANodeSaysBesideGoesWithABatchWrittenADocumentAtATime(t *testing.T) {
	docs := []Document{{ID: "one", JSON: []byte(`{"_id":"one"}`), Revision: 1}, {ID: "two", JSON: []byte(`{"_id":"two"}`), Revision: 2}}
	buf := BeginBatch(nil)
	for i := range docs {
		buf = AppendDocument(buf, &docs[i])
	}
	_, msg := EndBatch(buf, 7)
	msg = AppendBeside(msg, clusterPosition(2), 9, true, [][]byte{[]byte("an ended label 1")})
	want := (&Response{Result: ResultBatch, Batch: Batch{Documents: docs, Cursor: 7}, Position: clusterPosition(2), NodesRevision: 9,
		Draining: true, Ended: [][]byte{[]byte("an ended label 1")}}).Append(nil)
	if !bytes.Equal(msg[HeaderSize:], want) {
		t.Fatalf("beside a batch written a document at a time:\n%x\nand by Append:\n%x", msg[HeaderSize:], want)
	}
	var read Response
	if !read.Decode(msg[HeaderSize:]) || read.Result != ResultBatch || len(read.Batch.Documents) != 2 || read.Batch.Cursor != 7 ||
		!bytes.Equal(read.Position, clusterPosition(2)) || read.NodesRevision != 9 || !read.Draining || len(read.Ended) != 1 {
		t.Errorf("it is read as %+v", read)
	}
}

// The lists a cluster adds to an answer are counted against the room of the answer, as every
// list is: nodes, the sites of a node, the addresses of a site and the labels that are ended,
// each of entries that say nothing, do not become memory without bound.
func TestTheListsOfAClusterAreHeldToTheRoomOfTheirAnswer(t *testing.T) {
	const many = 5000
	nodes := NodeList{Revision: 1}
	sites := NodeList{Revision: 1, Nodes: []Node{{}}}
	addresses := NodeList{Revision: 1, Nodes: []Node{{Sites: []Site{{}}}}}
	var ended [][]byte
	for range many {
		nodes.Nodes = append(nodes.Nodes, Node{})
		sites.Nodes[0].Sites = append(sites.Nodes[0].Sites, Site{})
		addresses.Nodes[0].Sites[0].Addresses = append(addresses.Nodes[0].Sites[0].Addresses, "")
		ended = append(ended, []byte{})
	}
	for what, answer := range map[string]*Response{
		"nodes":                 {Result: ResultNodes, Nodes: nodes},
		"sites of one node":     {Result: ResultNodes, Nodes: sites},
		"addresses of one site": {Result: ResultNodes, Nodes: addresses},
		"labels that are ended": {Result: ResultDone, Ended: ended},
	} {
		whole := answer.Append(nil)
		read := Response{Room: 1 << 10}
		if read.Decode(whole) || !read.Over {
			t.Errorf("an answer of %d %s that say nothing is read in a room of 1 KiB (over: %v)", many, what, read.Over)
		}
		read = Response{}
		if !read.Decode(whole) {
			t.Errorf("an answer of %d %s is not read in the room an answer has", many, what)
		}
	}
}

// What a decoder keeps of a hello, of a welcome, of the labels that are ended and of a position
// that was lost is its own memory: the bytes the message lay in are used again for the next
// one, and what was read stays what it was.
func TestWhatIsKeptOfAClustersMessagesIsItsOwnMemory(t *testing.T) {
	hello := Hello{ProtocolMin: 1, ProtocolMax: 1, Position: string(clusterPosition(1)), Versions: "\x01", Cluster: "0123456789abcdef", Generation: "a generation 001"}
	message := hello.Append(nil)
	var readHello Hello
	ok := readHello.Decode(message)
	clear(message)
	if !ok || readHello != hello {
		t.Errorf("a hello, once its message is written over, reads as %+v", readHello)
	}

	welcome := Welcome{Protocol: 1, Cluster: []byte("0123456789abcdef"), Generation: []byte("a generation 001"), GenerationNumber: 2, NodeName: "one",
		Nodes:    NodeList{Revision: 5, Nodes: []Node{{Name: "one", Address: "one.example", Sites: []Site{{Name: "hall", Addresses: []string{"10.0.0.1"}}}}}},
		Position: clusterPosition(1), Ended: [][]byte{[]byte("an ended label 1")}, Versions: []byte{1}}
	message = welcome.Append(nil)
	var readWelcome Welcome
	ok = readWelcome.Decode(message)
	clear(message)
	if !ok || !reflect.DeepEqual(readWelcome, welcome) {
		t.Errorf("a welcome, once its message is written over, reads as %+v", readWelcome)
	}

	answer := Response{Result: ResultError, Ended: [][]byte{[]byte("an ended label 1"), []byte("an ended label 2")},
		Error: Error{Code: CodePositionLost, Message: "lost", Detail: DetailLost, Lost: LostPosition{Position: clusterPosition(1), Database: "data"}}}
	message = answer.Append(nil)
	var read Response
	ok = read.Decode(message)
	clear(message)
	if !ok || !reflect.DeepEqual(read, answer) {
		t.Errorf("an answer, once its message is written over, reads as %+v", read)
	}
}

// What will do is bits: a number too long for the field is read by its low bits, as the code
// generated from the definition reads it, and never as every permission there is.
func TestWhatWillDoIsReadByItsLowBits(t *testing.T) {
	message := appendVarint(appendTag(nil, 5, asVarint), 1<<32)
	var read Request
	if !read.Decode(message) || read.WillDo != 0 {
		t.Errorf("what will do, written as 1<<32, is read as %#x", read.WillDo)
	}
	message = appendVarint(appendTag(nil, 5, asVarint), 1<<32|uint64(WillDoPartial))
	if !read.Decode(message) || read.WillDo != WillDoPartial {
		t.Errorf("what will do, written as 1<<32 and the bit of a partial answer, is read as %#x", read.WillDo)
	}
}
