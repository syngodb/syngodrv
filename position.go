package syngodrv

import (
	"bytes"
	"encoding/binary"
	"errors"
	"sort"
	"sync"
)

// What a client keeps of a cluster's order: its position (doc/protocol.md, "A cluster"). A
// node gives entries with its welcome and beside the answers of what wrote; the client keeps,
// for each label, the entry that is further, and sends all it keeps with every request, so
// that whichever node it asks next has reached what the client was told. Against a Server it
// keeps nothing, and sends nothing.
//
// A label is sixteen bytes that are compared whole and never read. The client needs no clock:
// the times in a position are the nodes' own.

const (
	// positionVersion is the version of the position's form this driver writes and reads.
	positionVersion = 1
	// positionHead is the length of what stands before the entries: the version, the time
	// entries were dropped up to, and the count of the entries of the cluster's own group.
	positionHead = 10
	// positionEntry is the length of an entry: a label, a term, an index and a time.
	positionEntry = 40
	// positionMost is how many entries a position holds at the most: what its form can say.
	positionMost = 255
	// noTime is the time of an entry whose node vouched for no clock: the latest there is.
	noTime = ^uint64(0)
)

// label is the name of what an entry is of: compared whole, never read.
type label [16]byte

// reach is one entry: how far the client was told its label reached.
type reach struct {
	term, index uint64
	// time is the node's own clock when it answered for the entry, or noTime.
	time uint64
	// own says a node named the entry the cluster's own group's: it stays one, is sent with
	// every hello, and is never dropped for room.
	own bool
}

// further says an entry is beyond another of its label: a later term, then a larger index.
func (r reach) further(than reach) bool {
	if r.term != than.term {
		return r.term > than.term
	}
	return r.index > than.index
}

// errNoPosition says bytes a node sent as a position are none: the session they came on is
// ended, and the client goes elsewhere. errPositionVersion says they are in a version of the
// form this driver does not read, with the same end.
var (
	errNoPosition      = errors.New("syngodrv: what the node sent as a position is none")
	errPositionVersion = errors.New("syngodrv: the node sent a position in a version of its form this driver does not read")
)

// readPosition reads a position as a node sent it: the entries of the cluster's own group, the
// others, and the time entries were dropped up to. The version byte is judged first.
func readPosition(b []byte) (own, others []entry, dropped uint64, err error) {
	if len(b) == 0 {
		return nil, nil, 0, errNoPosition
	}
	if b[0] != positionVersion {
		return nil, nil, 0, errPositionVersion
	}
	if len(b) < positionHead || (len(b)-positionHead)%positionEntry != 0 {
		return nil, nil, 0, errNoPosition
	}
	dropped = binary.BigEndian.Uint64(b[1:])
	count, n := int(b[9]), (len(b)-positionHead)/positionEntry
	if count > n || n > positionMost {
		return nil, nil, 0, errNoPosition
	}
	for i := 0; i < n; i++ {
		at := b[positionHead+i*positionEntry:]
		e := entry{reach: reach{term: binary.BigEndian.Uint64(at[16:]), index: binary.BigEndian.Uint64(at[24:]), time: binary.BigEndian.Uint64(at[32:]), own: i < count}}
		copy(e.label[:], at)
		if e.own {
			own = append(own, e)
		} else {
			others = append(others, e)
		}
	}
	return own, others, dropped, nil
}

// entry is an entry with its label.
type entry struct {
	label label
	reach
}

// position is what a client keeps. It is safe for use by any number of goroutines.
type position struct {
	mu      sync.Mutex
	entries map[label]reach
	// dropped is the time up to which the client dropped entries for room: zero while it
	// dropped none.
	dropped uint64
	// most is how many entries are kept before the earliest is dropped.
	most int
	// whole and hello are what is sent, with every request and with every hello, as they were
	// last written: nil when something changed since.
	whole, hello []byte
}

func newPosition() *position {
	return &position{entries: map[label]reach{}, most: positionMost}
}

// merge takes what a node gave, in a welcome or beside an answer: for each label the further
// entry is kept. An entry that is not further changes nothing but this: a label once named
// the cluster's own stays one.
func (p *position) merge(b []byte) error {
	if len(b) == 0 {
		return nil
	}
	own, others, _, err := readPosition(b)
	if err != nil {
		return err
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	for _, list := range [][]entry{own, others} {
		for _, e := range list {
			was, held := p.entries[e.label]
			switch {
			case !held:
				p.entries[e.label] = e.reach
			case e.reach.further(was):
				e.own = e.own || was.own
				p.entries[e.label] = e.reach
			case e.own && !was.own:
				was.own = true
				p.entries[e.label] = was
			default:
				continue
			}
			p.whole, p.hello = nil, nil
		}
	}
	p.room()
	return nil
}

// room drops, past the number of entries the client keeps, the entry with the earliest time,
// never one of the cluster's own group, and raises "dropped up to" to that time. Among
// entries of one time the one of the lowest label goes, so that two clients told the same
// keep the same.
func (p *position) room() {
	for len(p.entries) > p.most {
		var first label
		var at reach
		found := false
		for l, r := range p.entries {
			if r.own {
				continue
			}
			if !found || r.time < at.time || (r.time == at.time && bytes.Compare(l[:], first[:]) < 0) {
				first, at, found = l, r, true
			}
		}
		if !found {
			// Every entry is the cluster's own group's: none is dropped, and the position
			// says as many as its form can (bytes).
			return
		}
		delete(p.entries, first)
		if at.time > p.dropped {
			p.dropped = at.time
		}
		p.whole, p.hello = nil, nil
	}
}

// letGo lets the entry of a label go, as a node said to: nothing of the label is remembered.
func (p *position) letGo(labels ...[]byte) {
	p.mu.Lock()
	defer p.mu.Unlock()
	for _, raw := range labels {
		if len(raw) != len(label{}) {
			continue
		}
		var l label
		copy(l[:], raw)
		if _, held := p.entries[l]; held {
			delete(p.entries, l)
			p.whole, p.hello = nil, nil
		}
	}
}

// lost lets go the entries a node said were lost, as the position its error carried names
// them: each only where the client still holds that very entry or one before it, so that an
// error that comes late takes nothing the client was given since.
func (p *position) lost(b []byte) {
	own, others, _, err := readPosition(b)
	if err != nil {
		return
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	for _, list := range [][]entry{own, others} {
		for _, e := range list {
			if held, ok := p.entries[e.label]; ok && !held.further(e.reach) {
				delete(p.entries, e.label)
				p.whole, p.hello = nil, nil
			}
		}
	}
}

// bytes is the whole position as it is sent with a request, nil while the client keeps
// nothing. What it returns is not changed afterwards.
func (p *position) bytes() []byte {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.whole == nil {
		p.whole = p.write(false)
	}
	return p.whole
}

// forHello is the entries of the cluster's own group as a hello carries them, nil while the
// client keeps none.
func (p *position) forHello() []byte {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.hello == nil {
		p.hello = p.write(true)
	}
	return p.hello
}

// write writes the position: the entries of the cluster's own group first, each list in the
// order of its labels, so that the same position is always the same bytes.
func (p *position) write(ownOnly bool) []byte {
	var own, others []entry
	for l, r := range p.entries {
		switch {
		case r.own:
			own = append(own, entry{l, r})
		case !ownOnly:
			others = append(others, entry{l, r})
		}
	}
	if len(own)+len(others) == 0 && (ownOnly || p.dropped == 0) {
		return nil
	}
	for _, list := range [][]entry{own, others} {
		sort.Slice(list, func(i, j int) bool { return bytes.Compare(list[i].label[:], list[j].label[:]) < 0 })
	}
	if len(own) > positionMost {
		own = own[:positionMost]
	}
	if len(own)+len(others) > positionMost {
		others = others[:positionMost-len(own)]
	}
	b := make([]byte, positionHead, positionHead+(len(own)+len(others))*positionEntry)
	b[0] = positionVersion
	if !ownOnly {
		binary.BigEndian.PutUint64(b[1:], p.dropped)
	}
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

// forget drops everything: the client keeps nothing of a cluster or a generation it has left.
func (p *position) forget() {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.entries, p.dropped, p.whole, p.hello = map[label]reach{}, 0, nil, nil
}
