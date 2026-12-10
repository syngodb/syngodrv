package syngodrv

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"testing"
)

// written is a position as a node writes it: the time entries were dropped up to, the entries
// of the cluster's own group, the others.
func written(dropped uint64, own, others []entry) []byte {
	b := make([]byte, positionHead)
	b[0] = positionVersion
	binary.BigEndian.PutUint64(b[1:], dropped)
	b[9] = byte(len(own))
	for _, list := range [][]entry{own, others} {
		for _, e := range list {
			b = append(b, e.label[:]...)
			b = binary.BigEndian.AppendUint64(b, e.term)
			b = binary.BigEndian.AppendUint64(b, e.index)
			b = binary.BigEndian.AppendUint64(b, e.time)
		}
	}
	return b
}

// of is an entry of the label named, which is the name padded to sixteen bytes.
func of(name string, term, index, time uint64) entry {
	var e entry
	copy(e.label[:], name)
	e.term, e.index, e.time = term, index, time
	return e
}

// kept reads back what a position sends: its own entries, the others, the time dropped up to.
func kept(t *testing.T, b []byte) (own, others []entry, dropped uint64) {
	t.Helper()
	if b == nil {
		return nil, nil, 0
	}
	own, others, dropped, err := readPosition(b)
	if err != nil {
		t.Fatalf("what the client sends is no position: %x: %v", b, err)
	}
	for i := range own {
		own[i].own = false
	}
	return own, others, dropped
}

func same(a, b []entry) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

// What a client keeps of what it was told (doc/protocol.md, "What a driver does with its
// position"): for each label one entry, the further, which has the later term, then the larger
// index; an entry a node gave as the cluster's own group's stays one, and those are what a
// hello carries; everything is sent with every request; and the same position is always the
// same bytes.
func TestAClientKeepsTheFurtherEntryOfEachLabel(t *testing.T) {
	p := newPosition()
	if p.bytes() != nil || p.forHello() != nil {
		t.Fatal("a client that was told nothing sends a position")
	}
	must := func(b []byte) {
		t.Helper()
		if err := p.merge(b); err != nil {
			t.Fatal(err)
		}
	}
	must(written(0, []entry{of("own", 2, 10, noTime)}, []entry{of("data", 3, 40, 1000), of("logs", 1, 7, 900)}))
	own, others, dropped := kept(t, p.bytes())
	if !same(own, []entry{of("own", 2, 10, noTime)}) || !same(others, []entry{of("data", 3, 40, 1000), of("logs", 1, 7, 900)}) || dropped != 0 {
		t.Fatalf("after one answer the client sends own %+v, others %+v, dropped up to %d", own, others, dropped)
	}
	// Further: a larger index of the term, and a later term with a smaller index. Not
	// further: a smaller index of the term, an earlier term with a larger index, the same.
	for _, step := range []struct {
		told entry
		then entry
	}{
		{of("data", 3, 41, 1100), of("data", 3, 41, 1100)},
		{of("data", 3, 39, 5000), of("data", 3, 41, 1100)},
		{of("data", 2, 900, 5000), of("data", 3, 41, 1100)},
		{of("data", 3, 41, 7777), of("data", 3, 41, 1100)},
		{of("data", 4, 2, 1200), of("data", 4, 2, 1200)},
		{of("data", 4, 2, noTime), of("data", 4, 2, 1200)},
		{of("data", 4, 3, noTime), of("data", 4, 3, noTime)},
	} {
		must(written(0, nil, []entry{step.told}))
		if _, others, _ := kept(t, p.bytes()); !same(others, []entry{step.then, of("logs", 1, 7, 900)}) {
			t.Fatalf("told %+v, the client keeps %+v, and should keep %+v", step.told, others, step.then)
		}
	}
	// A hello carries the entries of the cluster's own group, and no other; nothing of what
	// was dropped.
	if own, others, dropped := kept(t, p.forHello()); !same(own, []entry{of("own", 2, 10, noTime)}) || others != nil || dropped != 0 {
		t.Fatalf("a hello carries own %+v, others %+v, dropped %d", own, others, dropped)
	}
	// A label a node once named the cluster's own stays one, whichever way it is told later,
	// and a label told first among the others becomes one when a node names it so.
	must(written(0, nil, []entry{of("own", 2, 11, noTime)}))
	must(written(0, []entry{of("logs", 1, 7, 900)}, nil))
	own, others, _ = kept(t, p.bytes())
	if !same(own, []entry{of("logs", 1, 7, 900), of("own", 2, 11, noTime)}) || !same(others, []entry{of("data", 4, 3, noTime)}) {
		t.Fatalf("the client sends own %+v, others %+v", own, others)
	}
	// The same position is the same bytes, in whatever order it was told.
	q := newPosition()
	for _, b := range [][]byte{
		written(0, nil, []entry{of("data", 4, 3, noTime)}),
		written(0, []entry{of("own", 2, 11, noTime), of("logs", 1, 7, 900)}, nil),
	} {
		if err := q.merge(b); err != nil {
			t.Fatal(err)
		}
	}
	if !bytes.Equal(p.bytes(), q.bytes()) || !bytes.Equal(p.forHello(), q.forHello()) {
		t.Fatalf("one position is sent as two: %x and %x", p.bytes(), q.bytes())
	}
	// Nothing told changes nothing, and what was sent before is not changed under whoever
	// holds it.
	before := p.bytes()
	held := bytes.Clone(before)
	must(nil)
	must(written(0, nil, nil))
	must(written(0, nil, []entry{of("data", 9, 9, 9)}))
	if !bytes.Equal(before, held) {
		t.Fatal("what the client sent before was changed when it was told more")
	}
}

// Letting go (doc/protocol.md: "It lets an entry go when a node says so, and remembers nothing
// of the label"): a label a node says is ended; and the entry a node says was lost, unless the
// client was given a further one of that label since.
func TestAClientLetsAnEntryGoWhenANodeSaysSo(t *testing.T) {
	p := newPosition()
	if err := p.merge(written(0, []entry{of("own", 2, 10, noTime)}, []entry{of("data", 3, 40, 1000), of("logs", 1, 7, 900)})); err != nil {
		t.Fatal(err)
	}
	data, unknown := of("data", 0, 0, 0), of("never told", 0, 0, 0)
	p.letGo(data.label[:], unknown.label[:], []byte("not a label"))
	if own, others, _ := kept(t, p.bytes()); !same(own, []entry{of("own", 2, 10, noTime)}) || !same(others, []entry{of("logs", 1, 7, 900)}) {
		t.Fatalf("after a label was ended the client sends own %+v, others %+v", own, others)
	}
	// Told again later, the label is new: nothing of the entry it had is remembered.
	if err := p.merge(written(0, nil, []entry{of("data", 1, 1, 5)})); err != nil {
		t.Fatal(err)
	}
	if _, others, _ := kept(t, p.bytes()); !same(others, []entry{of("data", 1, 1, 5), of("logs", 1, 7, 900)}) {
		t.Fatalf("a label that was let go and told again is kept as %+v", others)
	}
	// Lost: the very entry, or one before it, goes; a further one the client was given since
	// stays; the cluster's own group's entry goes the same way.
	p.lost(written(0, nil, []entry{of("logs", 1, 7, 900)}))
	p.lost(written(0, nil, []entry{of("data", 1, 0, 0)}))
	p.lost(written(0, []entry{of("own", 2, 10, noTime)}, nil))
	p.lost([]byte("no position at all"))
	if own, others, _ := kept(t, p.bytes()); own != nil || !same(others, []entry{of("data", 1, 1, 5)}) {
		t.Fatalf("after entries were lost the client sends own %+v, others %+v", own, others)
	}
	p.lost(written(0, nil, []entry{of("data", 1, 9, 0)}))
	if p.bytes() != nil {
		t.Fatalf("an entry before the lost one is kept: %x", p.bytes())
	}
}

// Room (doc/protocol.md: "Past the number of entries it keeps, it drops the entry with the
// earliest time, never one of the cluster's own group, and raises 'dropped up to' to that
// time"). No time is the latest. What a position sends is never more than its form can say.
func TestAClientDropsTheEarliestEntryForRoom(t *testing.T) {
	p := newPosition()
	p.most = 4
	tell := func(own bool, e entry) {
		t.Helper()
		b := written(0, nil, []entry{e})
		if own {
			b = written(0, []entry{e}, nil)
		}
		if err := p.merge(b); err != nil {
			t.Fatal(err)
		}
	}
	tell(true, of("own", 1, 1, 5))
	tell(false, of("a", 1, 1, 300))
	tell(false, of("b", 1, 1, 100))
	tell(false, of("c", 1, 1, noTime))
	if _, _, dropped := kept(t, p.bytes()); dropped != 0 {
		t.Fatalf("with room for all, the client says it dropped entries up to %d", dropped)
	}
	// A fifth: the earliest goes, which is b, and not the cluster's own, though its time is
	// earlier still.
	tell(false, of("d", 1, 1, 200))
	own, others, dropped := kept(t, p.bytes())
	if !same(own, []entry{of("own", 1, 1, 5)}) || !same(others, []entry{of("a", 1, 1, 300), of("c", 1, 1, noTime), of("d", 1, 1, 200)}) || dropped != 100 {
		t.Fatalf("the client keeps own %+v, others %+v, dropped up to %d", own, others, dropped)
	}
	// "Dropped up to" only rises: an entry with an earlier time that comes and goes leaves it.
	tell(false, of("e", 1, 1, 50))
	if _, others, dropped := kept(t, p.bytes()); !same(others, []entry{of("a", 1, 1, 300), of("c", 1, 1, noTime), of("d", 1, 1, 200)}) || dropped != 100 {
		t.Fatalf("after an earlier entry came, the client keeps %+v, dropped up to %d", others, dropped)
	}
	tell(false, of("f", 1, 1, 400))
	tell(false, of("g", 1, 1, 500))
	if _, others, dropped := kept(t, p.bytes()); !same(others, []entry{of("c", 1, 1, noTime), of("f", 1, 1, 400), of("g", 1, 1, 500)}) || dropped != 300 {
		t.Fatalf("the client keeps %+v, dropped up to %d", others, dropped)
	}
	// An entry with no time is the latest: it goes last, and then everything was dropped.
	tell(false, of("h", 1, 1, noTime))
	tell(false, of("i", 1, 1, noTime))
	if _, others, dropped := kept(t, p.bytes()); len(others) != 3 || dropped != 500 {
		t.Fatalf("the client keeps %+v, dropped up to %d", others, dropped)
	}
	tell(false, of("j", 1, 1, noTime))
	if _, others, dropped := kept(t, p.bytes()); len(others) != 3 || dropped != noTime {
		t.Fatalf("the client keeps %+v, dropped up to %d", others, dropped)
	}
	// Among entries of one time the lowest label goes: two clients told the same keep the same.
	if _, others, _ := kept(t, p.bytes()); !same(others, []entry{of("h", 1, 1, noTime), of("i", 1, 1, noTime), of("j", 1, 1, noTime)}) {
		t.Fatalf("of entries of one time the client kept %+v", others)
	}
	// A hello carries the cluster's own group's entries, and says nothing of what was dropped
	// among the others.
	if own, others, dropped := kept(t, p.forHello()); !same(own, []entry{of("own", 1, 1, 5)}) || others != nil || dropped != 0 {
		t.Fatalf("after entries were dropped a hello carries own %+v, others %+v, dropped up to %d", own, others, dropped)
	}
	// What was dropped is still said when nothing else is kept.
	for _, name := range []string{"h", "i", "j"} {
		e := of(name, 0, 0, 0)
		p.letGo(e.label[:])
	}
	own = []entry{of("own", 1, 1, 5)}
	if got, others, dropped := kept(t, p.bytes()); !same(got, own) || others != nil || dropped != noTime {
		t.Fatalf("the client sends own %+v, others %+v, dropped up to %d", got, others, dropped)
	}
	ownEntry := of("own", 0, 0, 0)
	p.letGo(ownEntry.label[:])
	if got, others, dropped := kept(t, p.bytes()); p.bytes() == nil || got != nil || others != nil || dropped != noTime {
		t.Fatalf("a client that dropped entries and keeps none sends %x", p.bytes())
	}
	if p.forHello() != nil {
		t.Fatalf("a client that keeps no entry of the cluster's own group sends %x with its hello", p.forHello())
	}
	// The form says 255 entries at the most, and the client keeps no more by itself.
	wide := newPosition()
	for i := range 300 {
		if err := wide.merge(written(0, nil, []entry{of(fmt.Sprintf("l%03d", i), 1, 1, uint64(1000+i))})); err != nil {
			t.Fatal(err)
		}
	}
	if _, others, dropped := kept(t, wide.bytes()); len(others) != positionMost || dropped != 1000+44 || others[0] != of("l045", 1, 1, 1045) {
		t.Fatalf("told 300 entries the client sends %d, dropped up to %d, the first %+v", len(others), dropped, others[0])
	}
}

// What a node sends as a position is judged by its version first, then by its form: bytes that
// are none are refused whole, and change nothing of what the client keeps.
func TestWhatIsNoPositionIsRefusedWhole(t *testing.T) {
	p := newPosition()
	if err := p.merge(written(0, nil, []entry{of("data", 3, 40, 1000)})); err != nil {
		t.Fatal(err)
	}
	before := bytes.Clone(p.bytes())
	good := written(7, []entry{of("own", 1, 1, 1)}, []entry{of("data", 9, 9, 9)})
	other := bytes.Clone(good)
	other[0] = positionVersion + 1
	many := written(0, nil, nil)
	for i := range 256 {
		many = append(many, written(0, nil, []entry{of(fmt.Sprint(i), 1, 1, 1)})[positionHead:]...)
	}
	miscounted := bytes.Clone(good)
	miscounted[9] = 3
	for what, c := range map[string]struct {
		b    []byte
		want error
	}{
		"another version":                   {other, errPositionVersion},
		"another version and nothing more":  {[]byte{9}, errPositionVersion},
		"cut short":                         {good[:len(good)-1], errNoPosition},
		"a head alone, cut":                 {good[:5], errNoPosition},
		"more own entries than entries":     {miscounted, errNoPosition},
		"more entries than a position says": {many, errNoPosition},
	} {
		if err := p.merge(c.b); !errors.Is(err, c.want) {
			t.Errorf("%s: %v", what, err)
		}
		if !bytes.Equal(p.bytes(), before) {
			t.Fatalf("%s changed what the client keeps", what)
		}
	}
	// Leaving a cluster or a generation: nothing is kept.
	p.forget()
	if p.bytes() != nil || p.forHello() != nil {
		t.Fatal("a client that forgot everything sends a position")
	}
}
