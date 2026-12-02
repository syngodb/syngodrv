package syngodrv

import (
	"context"
	"net"
	"sync"
	"testing"
	"time"

	"github.com/syngodb/syngodrv/wire"
)

// served10Q is a server that welcomes every hello, answers every request with "done", and
// notes the user and the password of every hello it was sent.
func served10Q(mu *sync.Mutex, shown *[]string) func(context.Context) (net.Conn, error) {
	welcome := wire.Welcome{Protocol: protocol, ServerVersion: "7.0.0", Role: wire.RoleAdmin, MaxFrame: wire.MaxFrame, MaxMessage: 32 << 20, IdleSeconds: 300, MaxCursors: 16}
	return func(context.Context) (net.Conn, error) {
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
			*shown = append(*shown, hello.User+"|"+hello.Password)
			mu.Unlock()
			if wire.Send(far, wire.LoginFrame, wire.KindWelcome, 0, welcome.Append(wire.Begin(nil))) != nil {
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
}

// A client logs in with the password it was given until its OWN user is given another. The
// server keeps the users "s" and "ſ" (the long s) as two: it tells names apart by their small
// letters, and the long s is a small letter of its own. An administrator "s" who gives the
// user "ſ" a password has not changed its own, and goes on logging in with the one it has.
func TestAttack10QAClientThatGivesAnotherUserAPasswordKeepsItsOwn(t *testing.T) {
	var mu sync.Mutex
	var shown []string
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	for _, other := range []string{"ſ", "ſ and more"} {
		mine := "s"
		if other != "ſ" {
			mine = "s and more"
		}
		mu.Lock()
		shown = nil
		mu.Unlock()
		c, err := Connect(ctx, "syngodb://192.0.2.1:9", Login(mine, "the password of s"), Through(served10Q(&mu, &shown)))
		if err != nil {
			t.Fatal(err)
		}
		if err := c.PutUser(ctx, other, Read, "the password of another user"); err != nil {
			t.Fatal(err)
		}
		if err := c.Ping(ctx); err != nil {
			t.Fatal(err)
		}
		_ = c.Close()
		mu.Lock()
		for _, hello := range shown {
			if hello != mine+"|the password of s" {
				t.Errorf("after the user %q was given a password, the client of the user %q logged in as %q", other, mine, hello)
			}
		}
		mu.Unlock()
	}
}
