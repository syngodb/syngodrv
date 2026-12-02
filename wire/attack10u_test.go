package wire

import (
	"bytes"
	"encoding/binary"
	"io"
	"strings"
	"testing"
	"time"
)

// attack10uSecret is a password as it lies in a message.
const attack10uSecret = "the password of attack 10 U"

// attack10uSource hands out a stream so many bytes a read, and remembers every room it was
// asked to read into: the memory of the reader, as it was when the bytes arrived.
type attack10uSource struct {
	data  []byte
	step  int
	rooms [][]byte
}

func (s *attack10uSource) Read(p []byte) (int, error) {
	if len(s.data) == 0 {
		return 0, io.EOF
	}
	s.rooms = append(s.rooms, p)
	n := copy(p, s.data[:min(s.step, len(s.data))])
	s.data = s.data[n:]
	return n, nil
}

func attack10uFrame(b []byte, kind byte, last bool, number uint64, payload []byte) []byte {
	if !last {
		kind |= more
	}
	b = binary.BigEndian.AppendUint32(b, uint32(len(payload)))
	b = append(b, kind)
	b = binary.BigEndian.AppendUint64(b, number)
	return append(b, payload...)
}

// The rule (Reader.Forget, and the session that calls it): "neither the request nor the
// message it was read from holds it once the request is served, nor the frames the message
// came in". A message longer than the room the reader begins with arrives while the room is
// replaced by a larger one, twice. The rooms that were replaced hold the beginning of the
// message, and Forget must leave the password in none of the rooms the bytes arrived in.
func TestAttack10UAPasswordIsForgottenInTheRoomsItsReaderGrewOutOf(t *testing.T) {
	request := Request{Op: OpSetPassword, SetPassword: SetPassword{Old: attack10uSecret, New: strings.Repeat("n", 3000)}}
	payload := request.Append(nil)
	src := &attack10uSource{data: attack10uFrame(nil, KindRequest, true, 1, payload), step: 600}
	r := NewReader(src)
	kind, number, got, err := r.Next()
	if err != nil || kind != KindRequest || number != 1 || !bytes.Equal(got, payload) {
		t.Fatalf("the message is not read: kind %d, number %d, %d bytes, %v", kind, number, len(got), err)
	}
	// What the session does once the request is served.
	clear(got)
	r.Forget()
	for i, room := range src.rooms {
		if bytes.Contains(room, []byte(attack10uSecret)) {
			t.Errorf("the room of %d bytes that read %d was made into still holds the password after Forget", cap(room), i+1)
		}
	}
}

// The same rule, for a message that came in several frames: the reader puts it together in a
// memory of its own, which grows as the frames come. What it grew out of holds the beginning
// of the message, and Forget must leave the password in none of it.
func TestAttack10UAPasswordIsForgottenWhereAMessageInSeveralFramesWasPutTogether(t *testing.T) {
	payload := append([]byte(attack10uSecret), bytes.Repeat([]byte("n"), 40<<10)...)
	var announce [AnnounceSize]byte
	binary.BigEndian.PutUint64(announce[:], uint64(len(payload)))
	stream := attack10uFrame(nil, KindRequest, false, 1, announce[:])
	for at := 0; at < len(payload); at += 4 << 10 {
		end := min(at+4<<10, len(payload))
		stream = attack10uFrame(stream, KindRequest, end == len(payload), 1, payload[at:end])
	}
	src := &attack10uSource{data: stream, step: 4 << 10}
	r := NewReader(src)
	// Where the message is being put together, looked at before every read.
	var held [][]byte
	r.Await = func(int) {
		if cap(r.whole) > 0 {
			held = append(held, r.whole[:cap(r.whole)])
		}
	}
	kind, number, got, err := r.Next()
	if err != nil || kind != KindRequest || number != 1 || !bytes.Equal(got, payload) {
		t.Fatalf("the message is not read: kind %d, number %d, %d bytes, %v", kind, number, len(got), err)
	}
	clear(got)
	r.Forget()
	seen := map[*byte]bool{}
	for _, room := range held {
		if seen[&room[0]] {
			continue
		}
		seen[&room[0]] = true
		if bytes.Contains(room, []byte(attack10uSecret)) {
			t.Errorf("a memory of %d bytes the message was put together in still holds the password after Forget", cap(room))
		}
	}
}

// The same rule, for a message that was refused and passed unread (session.go, loop: "nobody
// knows whether a password lay in it, so the message is wiped as if one did"; ErrRefused:
// "read as it comes and thrown away, in a small room that holds nothing"). After Forget the
// password lies in none of the rooms the message passed through.
func TestAttack10UAMessageThatWasRefusedLeavesNothingWhereItPassed(t *testing.T) {
	payload := append(bytes.Repeat([]byte("n"), 20<<10), attack10uSecret...)
	src := &attack10uSource{data: attack10uFrame(nil, KindRequest, true, 1, payload), step: 600}
	r := NewReader(src)
	r.Announce = func(int) error { return ErrRefused }
	kind, number, _, err := r.Next()
	if err != ErrRefused || kind != KindRequest || number != 1 {
		t.Fatalf("the message did not pass as one that was refused: kind %d, number %d, %v", kind, number, err)
	}
	r.Forget()
	for i, room := range src.rooms {
		if bytes.Contains(room, []byte(attack10uSecret)) {
			t.Errorf("the room of %d bytes that read %d was made into still holds the password after Forget", cap(room), i+1)
			break
		}
	}
}

// The rule (Reader.Forget): "What was read ahead and not handed out yet stays", and what was
// handed out is wiped. Three messages arrive in one read, the third cut in its middle: each
// is read whole after the one before it was forgotten, and none of the earlier ones is left
// in the reader's memory. Then what a Forget costs a reader that holds the room of a frame of
// a megabyte is said (the session calls it for every request it refuses unread).
func TestAttack10UWhatWasReadAheadStaysWhenTheMessageBeforeItIsForgotten(t *testing.T) {
	one := append([]byte(attack10uSecret+" one "), bytes.Repeat([]byte("1"), 280)...)
	two := append([]byte(attack10uSecret+" two "), bytes.Repeat([]byte("2"), 280)...)
	three := append([]byte(attack10uSecret+" three "), bytes.Repeat([]byte("3"), 500)...)
	stream := attack10uFrame(nil, KindRequest, true, 1, one)
	stream = attack10uFrame(stream, KindRequest, true, 2, two)
	stream = attack10uFrame(stream, KindRequest, true, 3, three)
	src := &attack10uSource{data: stream, step: 1 << 20}
	r := NewReader(src)
	for i, want := range [][]byte{one, two, three} {
		kind, number, got, err := r.Next()
		if err != nil || kind != KindRequest || number != uint64(i+1) || !bytes.Equal(got, want) {
			t.Fatalf("message %d is not read as it was sent after the one before it was forgotten: kind %d, number %d, %d bytes, %v", i+1, kind, number, len(got), err)
		}
		clear(got)
		r.Forget()
		for _, gone := range [][]byte{one, two, three}[:i+1] {
			if bytes.Contains(r.buf[:cap(r.buf)], gone[:len(attack10uSecret)+4]) {
				t.Errorf("after message %d was forgotten the reader still holds a message it handed out", i+1)
			}
		}
	}

	large := bytes.Repeat([]byte("x"), MaxFrame)
	stream = attack10uFrame(nil, KindRequest, true, 1, large)
	for i := 0; i < 20; i++ {
		stream = attack10uFrame(stream, KindRequest, true, uint64(i+2), []byte("ping"))
	}
	r = NewReader(&attack10uSource{data: stream, step: 1 << 20})
	r.Limits(MaxFrame, MaxFrame)
	spent := time.Duration(0)
	for i := 0; i < 21; i++ {
		if _, _, _, err := r.Next(); err != nil {
			t.Fatal(err)
		}
		began := time.Now()
		r.Forget()
		if i > 0 {
			spent += time.Since(began)
		}
	}
	t.Logf("a reader that read one frame of a megabyte holds %d bytes, and each Forget after a request of 4 bytes takes %v", r.Held(), spent/20)
}
