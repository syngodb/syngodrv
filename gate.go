package syngodrv

import (
	"context"
	"sync"
)

// gate keeps the request that gives the client's own user another password apart from every
// other request: many pass at once, or the one that changes the password passes alone. It is
// a lock for readers and one writer that nobody waits for longer than their context lasts:
// with a plain one, a request whose answer never came held every later call of the client,
// whatever time that call was given.
//
// A writer that waits holds new readers back, so that it is not kept waiting for ever by
// requests that keep coming.
type gate struct {
	mu      sync.Mutex
	readers int
	writer  bool
	waiting int
	// moved is closed whenever somebody who waits may look again.
	moved chan struct{}
}

func (g *gate) signal() chan struct{} {
	if g.moved == nil {
		g.moved = make(chan struct{})
	}
	return g.moved
}

func (g *gate) wake() {
	if g.moved != nil {
		close(g.moved)
		g.moved = nil
	}
}

// pass lets a request through beside the others, when no password is being changed.
func (g *gate) pass(ctx context.Context) error {
	g.mu.Lock()
	for g.writer || g.waiting > 0 {
		moved := g.signal()
		g.mu.Unlock()
		select {
		case <-moved:
		case <-ctx.Done():
			return ctx.Err()
		}
		g.mu.Lock()
	}
	g.readers++
	g.mu.Unlock()
	return nil
}

// passed is called by whoever pass let through, when its request is over.
func (g *gate) passed() {
	g.mu.Lock()
	g.readers--
	g.wake()
	g.mu.Unlock()
}

// alone lets one request through when no other is on its way.
func (g *gate) alone(ctx context.Context) error {
	g.mu.Lock()
	g.waiting++
	for g.writer || g.readers > 0 {
		moved := g.signal()
		g.mu.Unlock()
		select {
		case <-moved:
		case <-ctx.Done():
			g.mu.Lock()
			g.waiting--
			g.wake()
			g.mu.Unlock()
			return ctx.Err()
		}
		g.mu.Lock()
	}
	g.waiting--
	g.writer = true
	g.mu.Unlock()
	return nil
}

// left is called by whoever alone let through, when its request is over.
func (g *gate) left() {
	g.mu.Lock()
	g.writer = false
	g.wake()
	g.mu.Unlock()
}
