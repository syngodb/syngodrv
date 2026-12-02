package syngodrv

import (
	"context"
	"net"
	"sync"
	"testing"
	"time"

	"github.com/syngodb/syngodrv/wire"
)

// The welcome of a login with a password gives the client a ticket, and the client shows it
// with that password on every connection it opens from then on: the server then tells the
// connections of a program that is logged in from whoever guesses from its address. A client
// shows none before it was given one, none that belonged to a password it has no longer, and
// takes the one the latest welcome gave.
func TestAClientShowsTheTicketItWasGiven(t *testing.T) {
	var mu sync.Mutex
	var shown []string
	gives := "the first ticket"
	welcome := wire.Welcome{Protocol: protocol, ServerVersion: "7.0.0", Role: wire.RoleAdmin, MaxFrame: wire.MaxFrame, MaxMessage: 32 << 20, IdleSeconds: 300, MaxCursors: 16}
	dial := func(context.Context) (net.Conn, error) {
		near, far := net.Pipe()
		go func() {
			defer far.Close()
			in := wire.NewReader(far)
			kind, _, payload, err := in.Next()
			var hello wire.Hello
			if err != nil || kind != wire.KindHello || !hello.Decode(payload) {
				return
			}
			mu.Lock()
			shown = append(shown, hello.Password+"|"+hello.Ticket)
			said := welcome
			said.Ticket = gives
			mu.Unlock()
			if wire.Send(far, wire.LoginFrame, wire.KindWelcome, 0, said.Append(wire.Begin(nil))) != nil {
				return
			}
			in.Limits(wire.MaxFrame, 32<<20)
			var req wire.Request
			for {
				kind, number, payload, err := in.Next()
				if err != nil || kind != wire.KindRequest || !req.Decode(payload) {
					return
				}
				resp := wire.Response{Result: wire.ResultDone}
				if wire.Send(far, wire.MaxFrame, wire.KindResponse, number, resp.Append(wire.Begin(nil))) != nil {
					return
				}
			}
		}()
		return near, nil
	}
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	c, err := Connect(ctx, "syngodb://192.0.2.1:9", Login("ann", "a password"), Connections(4), Through(dial))
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	// more makes the client open one more connection: the ones it has are held by transactions.
	var held []*Tx
	more := func() {
		t.Helper()
		tx, err := c.Database("shop").Begin(ctx)
		if err != nil {
			t.Fatal(err)
		}
		held = append(held, tx)
	}
	said := func() []string {
		mu.Lock()
		defer mu.Unlock()
		return append([]string(nil), shown...)
	}
	more() // on the first connection, the one Connect made
	more() // a second connection: it shows what the first was given
	mu.Lock()
	gives = "the second ticket"
	mu.Unlock()
	more() // a third: it still shows the first, and is given the second
	more() // a fourth shows the second
	want := []string{"a password|", "a password|the first ticket", "a password|the first ticket", "a password|the second ticket"}
	if got := said(); len(got) != len(want) || got[0] != want[0] || got[1] != want[1] || got[2] != want[2] || got[3] != want[3] {
		t.Fatalf("the hellos of four connections showed %q, want %q", got, want)
	}
	for _, tx := range held {
		tx.Rollback()
	}
	// Another password: the ticket of the old one is shown with it no more.
	if err := c.SetPassword(ctx, "a password", "another password"); err != nil {
		t.Fatal(err)
	}
	if _, err := c.Database("shop").Begin(ctx); err != nil {
		t.Fatal(err)
	}
	got := said()
	if last := got[len(got)-1]; last != "another password|" {
		t.Errorf("after another password the hello showed %q: the ticket of the old password went with the new one", last)
	}
}

// The client takes and sends no message longer than its own bound, whatever the welcome
// allows: a gibibyte, or what MaxMessage says. A welcome that allows more is served.
func TestAClientHoldsItselfToItsOwnLongestMessage(t *testing.T) {
	for name, c := range map[string]struct {
		welcome uint64
		option  int64
		want    uint64
	}{
		"a server that allows less than the client takes": {32 << 20, 0, 32 << 20},
		"a server that allows more than a gibibyte":       {1 << 40, 0, 1 << 30},
		"a client that was told to take more":             {1 << 40, 4 << 30, 4 << 30},
		"a client that was told to take less":             {32 << 20, 1 << 20, 1 << 20},
	} {
		welcome := wire.Welcome{Protocol: protocol, ServerVersion: "7.0.0", Role: wire.RoleAdmin, MaxFrame: wire.MaxFrame, MaxMessage: c.welcome, IdleSeconds: 300, MaxCursors: 16}
		dial := func(context.Context) (net.Conn, error) {
			near, far := net.Pipe()
			go func() {
				defer far.Close()
				in := wire.NewReader(far)
				if kind, _, _, err := in.Next(); err != nil || kind != wire.KindHello {
					return
				}
				_ = wire.Send(far, wire.LoginFrame, wire.KindWelcome, 0, welcome.Append(wire.Begin(nil)))
				_, _, _, _ = in.Next()
			}()
			return near, nil
		}
		options := []Option{Login("ann", "a password"), Through(dial)}
		if c.option > 0 {
			options = append(options, MaxMessage(c.option))
		}
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		client, err := Connect(ctx, "syngodb://192.0.2.1:9", options...)
		cancel()
		if err != nil {
			t.Errorf("%s: %v", name, err)
			continue
		}
		if got := client.message.Load(); got != c.want {
			t.Errorf("%s: the client takes messages of %d bytes, want %d", name, got, c.want)
		}
		_ = client.Close()
	}
}
