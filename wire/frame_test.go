package wire

import (
	"bytes"
	"encoding/binary"
	"errors"
	"io"
	"math/rand/v2"
	"slices"
	"testing"
	"testing/iotest"
)

// message makes the message Begin and an encoder would: room for a header, then the payload.
func message(payload []byte) []byte {
	return append(Begin(nil), payload...)
}

// frame makes one frame by hand.
func frame(kind byte, number uint64, payload []byte) []byte {
	out := make([]byte, HeaderSize, HeaderSize+len(payload))
	binary.BigEndian.PutUint32(out, uint32(len(payload)))
	out[4] = kind
	binary.BigEndian.PutUint64(out[5:], number)
	return append(out, payload...)
}

// announced is the frame that goes before a message in several frames: the length of the whole.
func announced(kind byte, number uint64, whole int) []byte {
	return frame(kind|more, number, binary.BigEndian.AppendUint64(nil, uint64(whole)))
}

func random(r *rand.Rand, n int) []byte {
	out := make([]byte, n)
	for i := range out {
		out[i] = byte(r.Uint32())
	}
	return out
}

// What is sent is what is read, whatever the size of the message and of the frames it is cut
// into, and however few bytes the connection hands over at a time.
func TestWhatIsSentIsRead(t *testing.T) {
	r := rand.New(rand.NewPCG(3, 9))
	for _, size := range []int{0, 1, 8, 9, 10, 100, 4095, 4096, 4097, 70_000, 300_000} {
		for _, cut := range []int{1, 7, 9, 64, 4096, MaxFrame} {
			if size/cut > 5000 {
				continue
			}
			var conn bytes.Buffer
			var sent [][]byte
			for i := 0; i < 3; i++ {
				payload := random(r, size)
				sent = append(sent, payload)
				if err := Send(&conn, cut, KindRequest, uint64(100+i), message(payload)); err != nil {
					t.Fatal(err)
				}
			}
			want := 3 * (size + HeaderSize*max(1, (size+cut-1)/cut))
			if size > cut {
				// A message in several frames is announced by one more.
				want += 3 * (HeaderSize + AnnounceSize)
			}
			if conn.Len() != want {
				t.Fatalf("%d bytes in frames of %d: %d bytes were written and %d expected", size, cut, conn.Len(), want)
			}
			for name, src := range map[string]io.Reader{
				"as it comes":                          bytes.NewReader(conn.Bytes()),
				"a byte at a time":                     iotest.OneByteReader(bytes.NewReader(conn.Bytes())),
				"half of what is asked":                iotest.HalfReader(bytes.NewReader(conn.Bytes())),
				"with the error beside the last bytes": iotest.DataErrReader(bytes.NewReader(conn.Bytes())),
			} {
				reader := NewReader(src)
				reader.Limits(MaxFrame, 1<<20)
				for i, want := range sent {
					kind, number, got, err := reader.Next()
					if err != nil || kind != KindRequest || number != uint64(100+i) || !bytes.Equal(got, want) {
						t.Fatalf("%d bytes in frames of %d, %s, message %d: kind %d, number %d, %d bytes, %v", size, cut, name, i, kind, number, len(got), err)
					}
				}
				if _, _, _, err := reader.Next(); err != io.EOF {
					t.Fatalf("%d bytes in frames of %d, %s: after the last message: %v", size, cut, name, err)
				}
			}
		}
	}
}

// A reader gives back the memory a large message took.
func TestAReaderKeepsLittleBetweenMessages(t *testing.T) {
	var conn bytes.Buffer
	large := make([]byte, 900_000)
	payloads := [][]byte{large, []byte("small"), large, large}
	for i := 0; i < patience+2; i++ {
		payloads = append(payloads, []byte("small"))
	}
	for _, payload := range payloads {
		if err := Send(&conn, 300_000, KindResponse, 1, message(payload)); err != nil {
			t.Fatal(err)
		}
	}
	reader := NewReader(&conn)
	reader.Limits(MaxFrame, 1<<20)
	for i, want := range payloads {
		_, _, payload, err := reader.Next()
		if err != nil || len(payload) != len(want) {
			t.Fatalf("message %d: %d bytes, %v", i, len(payload), err)
		}
		// While large messages keep coming the room stays; once enough small ones came in a
		// row it is given back.
		held := cap(reader.buf) + cap(reader.whole)
		switch {
		case i == 3 && held < len(large):
			t.Errorf("after the third large message the reader holds %d bytes: it lets go of its room between two large messages", held)
		case i == len(payloads)-1 && held > 2*keep:
			t.Errorf("after %d small messages the reader holds %d bytes", patience+2, held)
		}
	}
}

// What is not a frame of the protocol is refused, each for what it is.
func TestWhatIsNotAFrameIsRefused(t *testing.T) {
	join := func(parts ...[]byte) []byte { return bytes.Join(parts, nil) }
	going := func(kind byte) byte { return kind | more }
	// The header of a frame that says it holds one byte more than a frame ever may.
	oversized := frame(KindRequest, 1, nil)
	binary.BigEndian.PutUint32(oversized, MaxFrame+1)
	for name, c := range map[string]struct {
		conn           []byte
		frame, message int
		want           error
	}{
		"nothing":                         {nil, MaxFrame, 1 << 20, io.EOF},
		"half a header":                   {frame(KindRequest, 1, nil)[:5], MaxFrame, 1 << 20, io.ErrUnexpectedEOF},
		"half a payload":                  {frame(KindRequest, 1, []byte("payload"))[:12], MaxFrame, 1 << 20, io.ErrUnexpectedEOF},
		"a kind nobody knows":             {frame(9, 1, nil), MaxFrame, 1 << 20, ErrFrame},
		"the kind zero":                   {frame(0, 1, nil), MaxFrame, 1 << 20, ErrFrame},
		"a flag nobody knows":             {frame(KindRequest|0x40, 1, nil), MaxFrame, 1 << 20, ErrFrame},
		"a cancel with a payload":         {frame(KindCancel, 1, []byte("x")), MaxFrame, 1 << 20, ErrFrame},
		"a cancel that goes on":           {frame(going(KindCancel), 1, nil), MaxFrame, 1 << 20, ErrFrame},
		"a frame larger than any may be":  {oversized, MaxFrame, 1 << 30, ErrFrame},
		"a frame larger than the session": {frame(KindRequest, 1, make([]byte, 5000)), 4096, 1 << 20, ErrTooLarge},
		// A message in several frames is announced: its first frame holds its length and no more.
		"a message announced larger than the session":  {announced(KindRequest, 1, 9000), 4096, 8000, ErrTooLarge},
		"a message of one frame larger than a message": {frame(KindRequest, 1, make([]byte, 3000)), 4096, 2000, ErrTooLarge},
		"a message that was not announced":             {join(frame(going(KindRequest), 1, []byte("abc")), frame(KindRequest, 1, []byte("d"))), MaxFrame, 1 << 20, ErrFrame},
		"an announcement of nothing":                   {join(announced(KindRequest, 1, 0), frame(KindRequest, 1, nil)), MaxFrame, 1 << 20, ErrFrame},
		"an announcement and nothing after it":         {announced(KindRequest, 1, 5), MaxFrame, 1 << 20, io.ErrUnexpectedEOF},
		"a message that ends in the middle":            {join(announced(KindRequest, 1, 10), frame(going(KindRequest), 1, []byte("begun"))), MaxFrame, 1 << 20, io.ErrUnexpectedEOF},
		"more than was announced":                      {join(announced(KindRequest, 1, 3), frame(going(KindRequest), 1, []byte("ab")), frame(KindRequest, 1, []byte("cd"))), MaxFrame, 1 << 20, ErrFrame},
		"more than was announced, and going on":        {join(announced(KindRequest, 1, 3), frame(going(KindRequest), 1, []byte("ab")), frame(going(KindRequest), 1, []byte("cd"))), MaxFrame, 1 << 20, ErrFrame},
		"less than was announced":                      {join(announced(KindRequest, 1, 5), frame(going(KindRequest), 1, []byte("ab")), frame(KindRequest, 1, []byte("cd"))), MaxFrame, 1 << 20, ErrFrame},
		"frames of two kinds in one message":           {join(announced(KindRequest, 1, 2), frame(going(KindRequest), 1, []byte("a")), frame(KindResponse, 1, []byte("b"))), MaxFrame, 1 << 20, ErrFrame},
		"frames of two requests in one message":        {join(announced(KindRequest, 1, 2), frame(going(KindRequest), 1, []byte("a")), frame(KindRequest, 2, []byte("b"))), MaxFrame, 1 << 20, ErrFrame},
		"a cancel inside a message":                    {join(announced(KindRequest, 1, 2), frame(going(KindRequest), 1, []byte("a")), frame(KindCancel, 1, nil)), MaxFrame, 1 << 20, ErrFrame},
		"a frame that goes on and holds nothing":       {join(announced(KindRequest, 1, 1), frame(going(KindRequest), 1, nil), frame(KindRequest, 1, []byte("b"))), MaxFrame, 1 << 20, ErrFrame},
		"a later frame that goes on and holds nothing": {join(announced(KindRequest, 1, 2), frame(going(KindRequest), 1, []byte("a")), frame(going(KindRequest), 1, nil), frame(KindRequest, 1, []byte("b"))), MaxFrame, 1 << 20, ErrFrame},
	} {
		reader := NewReader(bytes.NewReader(c.conn))
		reader.Limits(c.frame, c.message)
		if _, _, payload, err := reader.Next(); !errors.Is(err, c.want) || payload != nil {
			t.Errorf("%s: %d bytes and %v, where %v is expected", name, len(payload), err, c.want)
		}
	}
	// A message whose last frame holds nothing is one all the same.
	reader := NewReader(bytes.NewReader(join(announced(KindRequest, 7, 5), frame(going(KindRequest), 7, []byte("whole")), frame(KindRequest, 7, nil))))
	if kind, number, payload, err := reader.Next(); err != nil || kind != KindRequest || number != 7 || string(payload) != "whole" {
		t.Errorf("a message whose last frame holds nothing: %q, %v", payload, err)
	}
	// Before the login a frame and a message hold little.
	reader = NewReader(bytes.NewReader(frame(KindHello, 0, make([]byte, LoginFrame+1))))
	if _, _, _, err := reader.Next(); !errors.Is(err, ErrTooLarge) {
		t.Errorf("a first message of more than %d bytes: %v", LoginFrame, err)
	}
}

// A cancel is a frame of its own, between two messages.
func TestCancelIsAFrame(t *testing.T) {
	var conn bytes.Buffer
	if err := Send(&conn, MaxFrame, KindRequest, 4, message([]byte("ask"))); err != nil {
		t.Fatal(err)
	}
	if err := Cancel(&conn, 4); err != nil {
		t.Fatal(err)
	}
	reader := NewReader(&conn)
	if kind, number, payload, err := reader.Next(); err != nil || kind != KindRequest || number != 4 || string(payload) != "ask" {
		t.Fatalf("the request: kind %d, number %d, %q, %v", kind, number, payload, err)
	}
	if !reader.Buffered() {
		t.Error("the cancel was read with the request, and the reader says nothing waits")
	}
	if kind, number, payload, err := reader.Next(); err != nil || kind != KindCancel || number != 4 || len(payload) != 0 {
		t.Fatalf("the cancel: kind %d, number %d, %q, %v", kind, number, payload, err)
	}
	if reader.Buffered() {
		t.Error("nothing waits, and the reader says something does")
	}
}

// Send refuses what Begin did not begin.
func TestSendWantsAMessageThatWasBegun(t *testing.T) {
	if err := Send(io.Discard, MaxFrame, KindRequest, 1, []byte("short")); !errors.Is(err, ErrFrame) {
		t.Errorf("a message without room for its header: %v", err)
	}
	if err := Send(io.Discard, 0, KindRequest, 1, message(nil)); !errors.Is(err, ErrFrame) {
		t.Errorf("frames of no bytes: %v", err)
	}
	if err := Send(brokenWriter{}, 4, KindRequest, 1, message([]byte("several frames"))); err == nil {
		t.Error("a connection that fails, and Send says nothing")
	}
}

type brokenWriter struct{}

func (brokenWriter) Write(p []byte) (int, error) { return 0, errors.New("the connection is gone") }

// Whatever comes from a connection, a reader neither panics nor hands out more than the session
// allows, and what it hands out is what a sender of those frames meant.
func FuzzReader(f *testing.F) {
	f.Add(frame(KindRequest, 1, []byte("payload")), uint16(64), uint16(128))
	f.Add(bytes.Join([][]byte{frame(KindRequest|more, 1, []byte("pay")), frame(KindRequest, 1, []byte("load"))}, nil), uint16(8), uint16(16))
	f.Add(frame(KindCancel, 9, nil), uint16(1), uint16(1))
	f.Add([]byte{0xff, 0xff, 0xff, 0xff, 3, 0, 0, 0, 1}, uint16(64), uint16(64))
	f.Fuzz(func(t *testing.T, conn []byte, frameLimit, messageLimit uint16) {
		reader := NewReader(iotest.OneByteReader(bytes.NewReader(conn)))
		reader.Limits(int(frameLimit), int(messageLimit))
		// The same bytes read by a second reader that is handed them all at once: the two agree.
		other := NewReader(bytes.NewReader(conn))
		other.Limits(int(frameLimit), int(messageLimit))
		for {
			kind, number, payload, err := reader.Next()
			kind2, number2, payload2, err2 := other.Next()
			if kind != kind2 || number != number2 || !bytes.Equal(payload, payload2) || (err == nil) != (err2 == nil) {
				t.Fatalf("a byte at a time: kind %d, number %d, %d bytes, %v; all at once: kind %d, number %d, %d bytes, %v", kind, number, len(payload), err, kind2, number2, len(payload2), err2)
			}
			if err != nil {
				if payload != nil {
					t.Fatalf("an error (%v) and a payload", err)
				}
				return
			}
			// A message is held to its limit, in one frame or in many; a limit below one byte is
			// one byte.
			if kind < KindHello || kind > KindCancel || len(payload) > max(int(messageLimit), 1) {
				t.Fatalf("kind %d and %d bytes, with frames of %d and messages of %d", kind, len(payload), frameLimit, messageLimit)
			}
		}
	})
}

// Whatever is sent in frames of whatever size is read back as it was.
func FuzzSend(f *testing.F) {
	f.Add([]byte("a message"), uint16(4), uint64(7))
	f.Add([]byte{}, uint16(1), uint64(0))
	// Found by this target on Windows: a message shorter than the frame that announces it.
	f.Add([]byte("ab"), uint16(1), uint64(0))
	// A number that four bytes do not hold: the number of a request is eight.
	f.Add([]byte("a message"), uint16(3), uint64(1)<<40+5)
	f.Fuzz(func(t *testing.T, payload []byte, cut uint16, number uint64) {
		if cut == 0 || len(payload)/int(cut) > 10_000 {
			return
		}
		var conn bytes.Buffer
		if err := Send(&conn, int(cut), KindResponse, number, message(payload)); err != nil {
			t.Fatal(err)
		}
		reader := NewReader(&conn)
		reader.Limits(MaxFrame, len(payload))
		kind, got, read, err := reader.Next()
		if err != nil || kind != KindResponse || got != number || !bytes.Equal(read, payload) {
			t.Fatalf("%d bytes in frames of %d: kind %d, number %d, %d bytes, %v", len(payload), cut, kind, got, len(read), err)
		}
	})
}

// The limit of a message is for the message. The frame that announces one in several frames
// holds 8 bytes and is no part of it: a session whose messages may be shorter than that still
// reads every message it allows, in frames of any size, and refuses one byte more.
func TestTheLimitOfAMessageIsNotForItsAnnouncement(t *testing.T) {
	for limit := 1; limit <= 2*AnnounceSize; limit++ {
		for size := 2; size <= limit+1; size++ {
			for cut := 1; cut < size; cut++ {
				payload := bytes.Repeat([]byte{'m'}, size)
				var conn bytes.Buffer
				if err := Send(&conn, cut, KindRequest, 9, message(payload)); err != nil {
					t.Fatal(err)
				}
				reader := NewReader(&conn)
				reader.Limits(MaxFrame, limit)
				kind, number, read, err := reader.Next()
				if size > limit {
					if err != ErrTooLarge {
						t.Fatalf("%d bytes in frames of %d, where a message may hold %d: %v", size, cut, limit, err)
					}
					continue
				}
				if err != nil || kind != KindRequest || number != 9 || !bytes.Equal(read, payload) {
					t.Fatalf("%d bytes in frames of %d, where a message may hold %d: kind %d, number %d, %d bytes, %v", size, cut, limit, kind, number, len(read), err)
				}
			}
		}
	}
}

// While the message read last is still in use, the header of what follows is read on the side:
// the message is not touched, whatever was read ahead and however the bytes arrive. And a header
// that was half read when the reader was sent away is not lost.
func TestAHeaderReadOnTheSideLeavesTheLastMessageAlone(t *testing.T) {
	r := rand.New(rand.NewPCG(4, 4))
	request := random(r, 3000)
	var conn bytes.Buffer
	if err := Send(&conn, MaxFrame, KindRequest, 7, message(request)); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 3; i++ {
		if err := Cancel(&conn, uint64(5+i)); err != nil {
			t.Fatal(err)
		}
	}
	following := random(r, 2000)
	if err := Send(&conn, MaxFrame, KindRequest, 8, message(following)); err != nil {
		t.Fatal(err)
	}
	all := conn.Bytes()
	for name, src := range map[string]func() io.Reader{
		"as it comes":      func() io.Reader { return bytes.NewReader(all) },
		"a byte at a time": func() io.Reader { return iotest.OneByteReader(bytes.NewReader(all)) },
		"in pieces that end inside a header": func() io.Reader {
			return io.MultiReader(bytes.NewReader(all[:3013]), bytes.NewReader(all[3013:3020]), bytes.NewReader(all[3020:3031]), bytes.NewReader(all[3031:]))
		},
	} {
		reader := NewReader(src())
		reader.Limits(MaxFrame, 1<<20)
		_, _, payload, err := reader.Next()
		if err != nil || !bytes.Equal(payload, request) {
			t.Fatalf("%s: the request: %v", name, err)
		}
		for i := 0; i < 3; i++ {
			kind, number, size, err := reader.Header()
			if err != nil || kind != KindCancel || number != uint64(5+i) || size != 0 {
				t.Fatalf("%s: header %d on the side: kind %d, number %d, size %d, %v", name, i, kind, number, size, err)
			}
			if !bytes.Equal(payload, request) {
				t.Fatalf("%s: the request was changed under whoever is using it, by header %d read on the side", name, i)
			}
		}
		// The reader goes on as if nothing had been read on the side.
		kind, number, payload, err := reader.Next()
		if err != nil || kind != KindRequest || number != 8 || !bytes.Equal(payload, following) {
			t.Fatalf("%s: the message after the headers: kind %d, number %d, %v", name, kind, number, err)
		}
	}
	// Sent away in the middle of a header: the bytes that were read are still the beginning of
	// the next frame, for Header and for Next alike.
	for _, then := range []string{"Header", "Next"} {
		late := &lateReader{parts: [][]byte{all[:3013], all[3013:3017], nil, all[3017:]}}
		reader := NewReader(late)
		reader.Limits(MaxFrame, 1<<20)
		if _, _, payload, err := reader.Next(); err != nil || !bytes.Equal(payload, request) {
			t.Fatal(err)
		}
		if _, _, _, err := reader.Header(); err != errLate {
			t.Fatalf("a header that stops after 4 bytes: %v", err)
		}
		if then == "Header" {
			if kind, number, _, err := reader.Header(); err != nil || kind != KindCancel || number != 5 {
				t.Errorf("the header, asked for again: kind %d, number %d, %v", kind, number, err)
			}
			continue
		}
		if kind, number, payload, err := reader.Next(); err != nil || kind != KindCancel || number != 5 || len(payload) != 0 {
			t.Errorf("the frame whose header was half read on the side: kind %d, number %d, %v", kind, number, err)
		}
		if kind, number, _, err := reader.Next(); err != nil || kind != KindCancel || number != 6 {
			t.Errorf("the frame after it: kind %d, number %d, %v", kind, number, err)
		}
	}
	// What is no frame is refused on the side as it is anywhere.
	reader := NewReader(bytes.NewReader(frame(KindCancel, 1, []byte("x"))))
	if _, _, _, err := reader.Header(); !errors.Is(err, ErrFrame) {
		t.Errorf("a cancel with a payload, read on the side: %v", err)
	}
	reader = NewReader(bytes.NewReader(nil))
	if _, _, _, err := reader.Header(); err != io.EOF {
		t.Errorf("a connection that ended, read on the side: %v", err)
	}
	reader = NewReader(bytes.NewReader(frame(KindCancel, 1, nil)[:4]))
	if _, _, _, err := reader.Header(); err != io.ErrUnexpectedEOF {
		t.Errorf("a connection that ended inside a header, read on the side: %v", err)
	}
}

var errLate = errors.New("told to wait no longer")

// lateReader hands out its parts one by one, and fails once where a part is nil.
type lateReader struct{ parts [][]byte }

func (l *lateReader) Read(p []byte) (int, error) {
	for len(l.parts) > 0 {
		if l.parts[0] == nil {
			l.parts = l.parts[1:]
			return 0, errLate
		}
		if len(l.parts[0]) == 0 {
			l.parts = l.parts[1:]
			continue
		}
		n := copy(p, l.parts[0])
		l.parts[0] = l.parts[0][n:]
		return n, nil
	}
	return 0, io.EOF
}

// wholes hands out, at each read, one message that was written: all of it when there is room.
type wholes struct {
	messages [][]byte
	reads    int
}

func (w *wholes) Read(p []byte) (int, error) {
	if len(w.messages) == 0 {
		return 0, io.EOF
	}
	w.reads++
	n := copy(p, w.messages[0])
	if w.messages[0] = w.messages[0][n:]; len(w.messages[0]) == 0 {
		w.messages = w.messages[1:]
	}
	return n, nil
}

// A reader that holds nothing reads the next message into the beginning of its room. A request
// and its answer take one read each then, where a message that arrived whole was often read in
// two parts: of small messages one after the other, three in eight were.
func TestAMessageThatArrivesWholeIsReadAtOnce(t *testing.T) {
	src := &wholes{}
	var sizes []int
	for i := 0; i < 500; i++ {
		size := (i*379 + 11) % 990
		sizes = append(sizes, size)
		var one bytes.Buffer
		if err := Send(&one, MaxFrame, KindRequest, uint64(i+1), append(Begin(nil), bytes.Repeat([]byte{byte(i)}, size)...)); err != nil {
			t.Fatal(err)
		}
		src.messages = append(src.messages, one.Bytes())
	}
	r := NewReader(src)
	for i, size := range sizes {
		kind, number, payload, err := r.Next()
		if err != nil || kind != KindRequest || number != uint64(i+1) || len(payload) != size || (size > 0 && (payload[0] != byte(i) || payload[size-1] != byte(i))) {
			t.Fatalf("message %d: kind %d, number %d, %d bytes of %d, %v", i, kind, number, len(payload), size, err)
		}
	}
	if src.reads != len(sizes) {
		t.Errorf("%d messages, each smaller than the room of a reader and arrived whole, took %d reads", len(sizes), src.reads)
	}
}

// counted is a connection that counts what was read from it, and hands out no more than it was
// allowed to: as a peer that sends its next message when the one before it was answered.
type counted struct {
	data        []byte
	read, until int
}

func (c *counted) Read(p []byte) (int, error) {
	if c.read >= c.until {
		return 0, io.EOF
	}
	n := copy(p, c.data[c.read:c.until])
	c.read += n
	return n, nil
}

// A reader that is asked to announces every message longer than it is told, once, with its
// length, when it has read no more of the connection than it reads to find a message: so that
// whoever needs room for a large message can make it, or wait for it, before the message is
// taken. What the announcement says is held to: see TestWhatIsNotAFrameIsRefused.
func TestALongMessageIsAnnouncedBeforeItIsRead(t *testing.T) {
	r := rand.New(rand.NewPCG(5, 11))
	for _, cut := range []int{4096, MaxFrame} {
		var conn bytes.Buffer
		sizes := []int{10, 500_000, 70, 3_000_000, 64 << 10, 64<<10 + 1, 0, 1 << 20, 1<<20 + 1}
		var sent [][]byte
		var ends []int
		for i, size := range sizes {
			sent = append(sent, random(r, size))
			if err := Send(&conn, cut, KindRequest, uint64(i+1), message(sent[i])); err != nil {
				t.Fatal(err)
			}
			ends = append(ends, conn.Len())
		}
		src := &counted{data: conn.Bytes()}
		reader := NewReader(src)
		reader.Limits(MaxFrame, 8<<20)
		var told []int
		taken := 0 // the bytes of the messages that were handed out, with their frames
		reader.Over = 64 << 10
		reader.Announce = func(length int) error {
			told = append(told, length)
			// What was read of the message before it is announced: a header or two, and what the
			// reader reads with them into the room it holds, which is never more than a reader
			// holds without asking (Over, when the messages before were that long).
			if ahead := src.read - taken; ahead > 2*HeaderSize+AnnounceSize+reader.Over+keep {
				t.Errorf("frames of %d: a message of %d bytes is announced when %d bytes were read of it already", cut, length, ahead)
			}
			return nil
		}
		for i := range sizes {
			src.until = ends[i]
			_, number, payload, err := reader.Next()
			if err != nil || number != uint64(i+1) || !bytes.Equal(payload, sent[i]) {
				t.Fatalf("frames of %d, message %d: number %d, %d bytes, %v", cut, i, number, len(payload), err)
			}
			if reader.Pending() != 0 || src.read != ends[i] {
				t.Fatalf("frames of %d, message %d: %d bytes read of %d, %d waiting", cut, i, src.read, ends[i], reader.Pending())
			}
			taken = src.read
			// A session gives the room of a large message back when it has answered it.
			if len(payload) > reader.Over {
				reader.Release()
			}
		}
		if want := []int{500_000, 3_000_000, 64<<10 + 1, 1 << 20, 1<<20 + 1}; !slices.Equal(told, want) {
			t.Errorf("frames of %d: the messages announced were %v, want %v", cut, told, want)
		}
	}
	// What the announcement answers is what Next answers, and nothing more is read.
	var conn bytes.Buffer
	_ = Send(&conn, MaxFrame, KindRequest, 1, message(make([]byte, 300_000)))
	_ = Send(&conn, MaxFrame, KindRequest, 2, message(make([]byte, 5_000_000)))
	for i, limit := range []int{1000, 400_000} {
		src := &counted{data: conn.Bytes(), until: conn.Len()}
		reader := NewReader(src)
		reader.Limits(MaxFrame, 8<<20)
		refused := errors.New("no room")
		reader.Over = limit
		reader.Announce = func(int) error { return refused }
		var err error
		var kind byte
		var number uint64
		for n := 0; err == nil && n < 3; n++ {
			kind, number, _, err = reader.Next()
		}
		// The message that was refused is named: whoever refuses it can answer it.
		if err != refused || kind != KindRequest || number != uint64(i+1) {
			t.Errorf("an announcement that is refused: kind %d, number %d, %v", kind, number, err)
		}
		// The first message was read, and with it as much of the second as the room of the
		// first had left: a peer that sends ahead of its answers is read ahead that far.
		if most := []int{keep, 2*(300_000+HeaderSize) + keep}[i]; src.read > most {
			t.Errorf("after an announcement was refused %d bytes of the connection were read, and %d at the most were to be", src.read, most)
		}
	}
}

// A message its reader refuses when it is announced passes unread: Next returns its kind and
// its number with ErrRefused once the whole of it has come, the reader has made no room for
// it, and the message after it is read as if nothing had been. In one frame and in several,
// and however the bytes arrive.
func TestAMessageThatIsRefusedPassesAndTheNextIsRead(t *testing.T) {
	r := rand.New(rand.NewPCG(7, 13))
	for _, cut := range []int{1000, 4096, MaxFrame} {
		sizes := []int{10, 500_000, 70, 3_000_000, 64<<10 + 1, 200, 1<<20 + 1, 5}
		var conn bytes.Buffer
		var sent [][]byte
		for i, size := range sizes {
			sent = append(sent, random(r, size))
			if err := Send(&conn, cut, KindRequest, uint64(i+1), message(sent[i])); err != nil {
				t.Fatal(err)
			}
		}
		for name, src := range map[string]io.Reader{
			"as it comes":                          bytes.NewReader(conn.Bytes()),
			"half of what is asked":                iotest.HalfReader(bytes.NewReader(conn.Bytes())),
			"with the error beside the last bytes": iotest.DataErrReader(bytes.NewReader(conn.Bytes())),
			"a byte at a time":                     iotest.OneByteReader(bytes.NewReader(conn.Bytes())),
		} {
			reader := NewReader(src)
			reader.Limits(MaxFrame, 8<<20)
			reader.Over = 64 << 10
			var told []int
			reader.Announce = func(length int) error {
				told = append(told, length)
				return ErrRefused
			}
			awaited := 0
			reader.Await = func(begun int) {
				if begun > 0 {
					awaited++
				}
			}
			for i, want := range sent {
				kind, number, got, err := reader.Next()
				if len(want) > reader.Over {
					if err != ErrRefused || kind != KindRequest || number != uint64(i+1) || got != nil {
						t.Fatalf("frames of %d, %s: a message of %d bytes that was refused: kind %d, number %d, %d bytes, %v", cut, name, len(want), kind, number, len(got), err)
					}
					if reader.Midway() {
						t.Fatalf("frames of %d, %s: after a message that passed the reader says it is in the middle of one", cut, name)
					}
					continue
				}
				if err != nil || kind != KindRequest || number != uint64(i+1) || !bytes.Equal(got, want) {
					t.Fatalf("frames of %d, %s: the message of %d bytes after one that passed: kind %d, number %d, %d bytes, %v", cut, name, len(want), kind, number, len(got), err)
				}
			}
			if _, _, _, err := reader.Next(); err != io.EOF {
				t.Fatalf("frames of %d, %s: after the last message: %v", cut, name, err)
			}
			if len(told) != 4 {
				t.Fatalf("frames of %d, %s: %d messages were announced, and 4 are longer than a reader holds of its own: %v", cut, name, len(told), told)
			}
			// What the reader holds is what the small messages took, and the room a frame's
			// header is read in: never the megabytes that passed.
			if held := reader.Held(); held > 2*reader.Over+passRoom {
				t.Fatalf("frames of %d, %s: the reader holds %d bytes after messages it refused", cut, name, held)
			}
			if awaited == 0 {
				t.Fatalf("frames of %d, %s: whoever gives a message its time was told nothing while one passed", cut, name)
			}
		}
	}
}

// A message that is let pass is held to what was announced, like one that is read, and a
// connection that ends in the middle of it is one that ended in the middle of a message.
func TestAMessageThatPassesIsHeldToWhatWasAnnounced(t *testing.T) {
	refusing := func(data []byte) (*Reader, error) {
		reader := NewReader(bytes.NewReader(data))
		reader.Limits(1500, 8<<20)
		reader.Over = 100
		reader.Announce = func(int) error { return ErrRefused }
		_, _, _, err := reader.Next()
		return reader, err
	}
	part := bytes.Repeat([]byte{'p'}, 400)
	more := func(kind byte, number uint64, payload []byte) []byte {
		f := frame(kind, number, payload)
		f[4] |= 0x80
		return f
	}
	for name, c := range map[string]struct {
		data []byte
		want error
	}{
		"as announced":                       {append(append(announced(KindRequest, 3, 800), more(KindRequest, 3, part)...), frame(KindRequest, 3, part)...), ErrRefused},
		"more than announced":                {append(append(announced(KindRequest, 3, 700), more(KindRequest, 3, part)...), frame(KindRequest, 3, part)...), ErrFrame},
		"less than announced":                {append(append(announced(KindRequest, 3, 900), more(KindRequest, 3, part)...), frame(KindRequest, 3, part)...), ErrFrame},
		"a frame of another request":         {append(append(announced(KindRequest, 3, 800), more(KindRequest, 3, part)...), frame(KindRequest, 4, part)...), ErrFrame},
		"a frame of another kind":            {append(append(announced(KindRequest, 3, 800), more(KindRequest, 3, part)...), frame(KindResponse, 3, part)...), ErrFrame},
		"a frame that holds nothing":         {append(append(announced(KindRequest, 3, 800), more(KindRequest, 3, nil)...), frame(KindRequest, 3, part)...), ErrFrame},
		"ended after the announcing":         {announced(KindRequest, 3, 800), io.ErrUnexpectedEOF},
		"ended in the middle":                {append(announced(KindRequest, 3, 800), more(KindRequest, 3, part)[:200]...), io.ErrUnexpectedEOF},
		"one frame, ended in it":             {frame(KindRequest, 3, part)[:300], io.ErrUnexpectedEOF},
		"one frame, whole":                   {frame(KindRequest, 3, part), ErrRefused},
		"one frame, with what follows":       {append(frame(KindRequest, 3, part), frame(KindRequest, 4, []byte("next"))...), ErrRefused},
		"a frame longer than a frame may be": {append(append(announced(KindRequest, 3, 3000), more(KindRequest, 3, bytes.Repeat([]byte{'p'}, 2000))...), frame(KindRequest, 3, bytes.Repeat([]byte{'p'}, 1000))...), ErrTooLarge},
		"a frame that asks to stop in it":    {append(append(announced(KindRequest, 3, 800), more(KindRequest, 3, part)...), frame(KindCancel, 3, nil)...), ErrFrame},
		"more than announced, and going on":  {append(append(announced(KindRequest, 3, 700), more(KindRequest, 3, part)...), more(KindRequest, 3, part)...), ErrFrame},
		"a frame between that holds nothing": {append(append(append(announced(KindRequest, 3, 800), more(KindRequest, 3, part)...), more(KindRequest, 3, nil)...), frame(KindRequest, 3, part)...), ErrFrame},
		"a last frame that holds nothing":    {append(append(announced(KindRequest, 3, 400), more(KindRequest, 3, part)...), frame(KindRequest, 3, nil)...), ErrRefused},
	} {
		reader, err := refusing(c.data)
		if err != c.want {
			t.Errorf("%s: %v, and %v was expected", name, err, c.want)
			continue
		}
		if name == "one frame, with what follows" {
			reader.Announce = nil
			if kind, number, got, err := reader.Next(); err != nil || kind != KindRequest || number != 4 || string(got) != "next" {
				t.Errorf("%s: the message that follows: kind %d, number %d, %q, %v", name, kind, number, got, err)
			}
		}
	}
}

// Whatever comes from a connection, a reader that refuses every message it is announced sees
// what a reader that takes them sees, message for message: the same kinds and numbers, an
// error wherever the other has one, and ErrRefused, with nothing handed out, exactly where the
// other hands out a message that was announced. So a message that passes is held to every
// rule a message that is read is held to, and leaves the reader where the other one stands.
func FuzzRefusing(f *testing.F) {
	f.Add(frame(KindRequest, 1, []byte("payload")), uint16(64), uint16(128), uint8(3))
	f.Add(bytes.Join([][]byte{announced(KindRequest, 1, 7), frame(KindRequest|more, 1, []byte("pay")), frame(KindRequest, 1, []byte("load")), frame(KindRequest, 2, []byte("next"))}, nil), uint16(8), uint16(16), uint8(2))
	f.Add(bytes.Join([][]byte{announced(KindRequest, 1, 9), frame(KindRequest|more, 1, []byte("pay")), frame(KindRequest, 1, []byte("load"))}, nil), uint16(8), uint16(16), uint8(0))
	f.Add(bytes.Join([][]byte{announced(KindRequest, 1, 7), frame(KindRequest|more, 1, []byte("pay")), frame(KindRequest, 2, []byte("load"))}, nil), uint16(8), uint16(16), uint8(1))
	f.Add(frame(KindCancel, 9, nil), uint16(1), uint16(1), uint8(0))
	f.Fuzz(func(t *testing.T, conn []byte, frameLimit, messageLimit uint16, over uint8) {
		taking := NewReader(bytes.NewReader(conn))
		taking.Limits(int(frameLimit), int(messageLimit))
		var readers []*Reader
		for _, src := range []io.Reader{bytes.NewReader(conn), iotest.OneByteReader(bytes.NewReader(conn))} {
			refusing := NewReader(src)
			refusing.Limits(int(frameLimit), int(messageLimit))
			refusing.Over = int(over)
			refusing.Announce = func(int) error { return ErrRefused }
			readers = append(readers, refusing)
		}
		for {
			kind, number, payload, err := taking.Next()
			for i, refusing := range readers {
				kind2, number2, payload2, err2 := refusing.Next()
				switch {
				case err == nil && len(payload) > int(over):
					if err2 != ErrRefused || kind2 != kind || number2 != number || payload2 != nil {
						t.Fatalf("reader %d: a message of %d bytes (kind %d, number %d) that is refused: kind %d, number %d, %d bytes, %v", i, len(payload), kind, number, kind2, number2, len(payload2), err2)
					}
					if refusing.Midway() {
						t.Fatalf("reader %d: in the middle of a message after one passed", i)
					}
				case err == nil:
					if err2 != nil || kind2 != kind || number2 != number || !bytes.Equal(payload, payload2) {
						t.Fatalf("reader %d: a message of %d bytes that is not announced: kind %d, number %d, %d bytes, %v", i, len(payload), kind2, number2, len(payload2), err2)
					}
				default:
					if err2 == nil || err2 == ErrRefused {
						t.Fatalf("reader %d: where a reader that takes its messages fails (%v), one that refuses them says %v", i, err, err2)
					}
				}
				if refusing.Held() > 2*int(messageLimit)+2*MaxFrame {
					t.Fatalf("reader %d holds %d bytes", i, refusing.Held())
				}
			}
			if err != nil {
				return
			}
		}
	})
}

// stalling hands out what it holds and then says, once, that the time to wait is over, as a
// connection does that was told to wait no longer.
type stalling struct {
	data    []byte
	stalled bool
}

var errStalled = errors.New("the time to wait is over")

func (s *stalling) Read(p []byte) (int, error) {
	if len(s.data) == 0 {
		s.stalled = true
		return 0, errStalled
	}
	n := copy(p, s.data)
	s.data = s.data[n:]
	return n, nil
}

// A message that stops arriving while it passes leaves the reader in the middle of a message,
// in one frame as in several: whoever reads the connection must not take the rest of it, when
// it comes, for the beginning of the next message.
func TestAMessageThatStallsWhileItPassesIsInTheMiddle(t *testing.T) {
	part := bytes.Repeat([]byte{'p'}, 400)
	for name, data := range map[string][]byte{
		"one frame":      frame(KindRequest, 3, part)[:HeaderSize+150],
		"several frames": append(announced(KindRequest, 3, 800), frame(KindRequest|more, 3, part)[:HeaderSize+150]...),
	} {
		reader := NewReader(&stalling{data: data})
		reader.Limits(MaxFrame, 8<<20)
		reader.Over = 100
		reader.Announce = func(int) error { return ErrRefused }
		_, _, _, err := reader.Next()
		if err != errStalled || !reader.Midway() {
			t.Errorf("%s: %v, and in the middle of a message: %v", name, err, reader.Midway())
		}
	}
}

// While a message passes, whoever gives a message its time is told before every read how far
// the message has come: also inside a frame, where nothing else would tell. A sender that
// stalls in the middle of a megabyte is then held to the time a megabyte has.
func TestTheTimeOfAMessageIsToldWhileItPasses(t *testing.T) {
	payload := bytes.Repeat([]byte{'p'}, 200<<10)
	for name, data := range map[string][]byte{
		"one frame":      frame(KindRequest, 3, payload),
		"several frames": append(announced(KindRequest, 3, len(payload)), frame(KindRequest, 3, payload)...),
	} {
		reader := NewReader(iotest.HalfReader(bytes.NewReader(data)))
		reader.Limits(MaxFrame, 8<<20)
		reader.Over = 100
		reader.Announce = func(int) error { return ErrRefused }
		furthest, told := 0, 0
		reader.Await = func(begun int) {
			if begun < furthest {
				t.Errorf("%s: told %d bytes after %d", name, begun, furthest)
			}
			furthest, told = begun, told+1
		}
		if _, _, _, err := reader.Next(); err != ErrRefused {
			t.Fatalf("%s: %v", name, err)
		}
		if furthest < len(payload)-2*passRoom || told < 4 {
			t.Errorf("%s: told %d times, the last at %d bytes of %d", name, told, furthest, len(payload))
		}
	}
}
