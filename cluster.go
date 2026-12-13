package syngodrv

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"net"
	"slices"
	"strings"
	"time"

	"github.com/syngodb/syngodrv/wire"
)

// A cluster (doc/protocol.md, "A cluster"). SyngoDB Scale speaks the protocol of a Server with
// additions, and a client that meets one keeps by itself what a program should never have to
// know: which nodes there are, which of them is near, and where to go when one drains, dies or
// is behind. One address is enough to begin: the welcome of any node tells the others. Against
// a Server none of this does anything: there is one place, the address the program gave.

// What a cluster says that a Server never does.
var (
	// ErrNotFresh is returned when no node the client could reach was able to answer as
	// freshly as was asked, or had reached what the client was told before.
	ErrNotFresh = errors.New("syngodrv: no node could answer as freshly as was asked")
	// ErrNoMajority is returned when the nodes the client could reach are cut off from most
	// of their cluster.
	ErrNoMajority = errors.New("syngodrv: the cluster's nodes that were reached are cut off from most of it")
	// ErrNotComplete is returned when the whole answer cannot be given.
	ErrNotComplete = errors.New("syngodrv: the whole answer cannot be given")
	// ErrClocksDisagree is returned for a write that sets an expiry by a length of time while
	// the clocks of a pair of nodes disagree.
	ErrClocksDisagree = errors.New("syngodrv: an expiry by a length of time is not taken while the nodes' clocks disagree")
	// ErrPositionUnknown is returned when a node that goes on alone does not hold something
	// this client was told before by another: a person decides there which of them is right.
	// Nothing was done.
	ErrPositionUnknown = errors.New("syngodrv: the node does not hold what this client was told before")
	// ErrPositionLost is returned, once, when something this client was told of was lost by
	// the cluster. Nothing of the request was done, the client has let go of what was lost,
	// and the program decides whether to ask again.
	ErrPositionLost = errors.New("syngodrv: the cluster lost something this client was told of; nothing was done")
	// ErrOtherCluster is returned when an address leads to another cluster, or another
	// generation of the cluster, than the one this client first met: to a Server where it met
	// a cluster, or the other way. A client never changes its cluster by itself.
	ErrOtherCluster = errors.New("syngodrv: not the cluster this client first met")
)

// Strict has the client hold to the addresses it was given, whatever the cluster's nodes tell
// it of the others: it asks those nodes and no other. The same is said in an address with
// ?strict=true. It is for a program that knows why it must not follow the cluster.
func Strict() Option { return func(c *config) { c.strict = true } }

// place is a node the client may ask: one of the addresses it was given, or one a node of the
// cluster told it of. Everything of it but idle's connections is under the client's lock.
type place struct {
	addr address
	// name is the node's name, once a welcome or the list said it.
	name string
	// given says the program gave the address: the client never gives it up. A place that
	// was learned is dropped when the list no longer names it.
	given bool
	// near says the address in use is one the node states for the site this client is in.
	near bool
	// idle are the connections to the node that wait to be used.
	idle []*conn
	// trip is the round trip to the node as the client measured it, smoothed; zero before the
	// first measure.
	trip time.Duration
	// aside says the node could not be reached, or said it cannot serve: it is not asked
	// while another serves, until the client's next look at its nodes.
	aside bool
	// leaving says the node takes no new session: it is draining.
	leaving bool
	// gone says the list no longer names the node: its connections are closed as they come
	// back.
	gone bool
}

// usable says a place is one to ask before any that is not.
func (p *place) usable() bool { return !p.aside && !p.leaving && !p.gone }

// measured smooths a measure of the round trip into what the client holds of the place, as
// TCP smooths its own (RFC 6298): seven parts of what it held, one of what it measured.
func (p *place) measured(took time.Duration) {
	if took <= 0 {
		return
	}
	if p.trip == 0 {
		p.trip = took
		return
	}
	p.trip += (took - p.trip) / 8
}

// better says a place is asked before another: one that is usable, then one of the client's
// own site, then the shorter round trip, a place never measured last.
func better(a, b *place) bool {
	if a.usable() != b.usable() {
		return a.usable()
	}
	if a.near != b.near {
		return a.near
	}
	if (a.trip == 0) != (b.trip == 0) {
		return a.trip != 0
	}
	return a.trip < b.trip
}

// cluster is what a client holds of the cluster it met. All of it is under the client's lock.
type cluster struct {
	// met says a welcome was read: id and generation are then what the client holds to, both
	// empty for a Server. number is the generation's number, which is for people.
	met            bool
	id, generation []byte
	number         uint64
	// revision is the revision of the list of nodes the client holds.
	revision uint64
	// site is the site this client is in, as the site addresses of the nodes say; empty when
	// the address it dialled is no site address.
	site string
	// preferred is the place asked first. It changes when it fails, and when the client's
	// loop finds another better: not between two requests.
	preferred *place
	// turn is which other place the loop measures next.
	turn int
	// looping says the loop runs; stop ends it.
	looping bool
	stop    chan struct{}
}

// clustered says the client met a cluster, and not a Server.
func (c *Client) clustered() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.cl.met && len(c.cl.id) > 0
}

// hostPort reads an address a node states, a host with a port or without one, into what is
// dialled and the host a certificate is checked for.
func hostPort(text string) (hostport, host string) {
	if h, p, err := net.SplitHostPort(text); err == nil && h != "" && p != "" {
		return net.JoinHostPort(h, p), h
	}
	host = strings.TrimSuffix(strings.TrimPrefix(text, "["), "]")
	return net.JoinHostPort(host, DefaultPort), host
}

// pick is the place to ask next, of those not tried yet for the request: the preferred one
// while it is usable, else the best. nil when every place was tried.
func (c *Client) pick(tried map[*place]bool) *place {
	c.mu.Lock()
	defer c.mu.Unlock()
	if p := c.cl.preferred; p != nil && p.usable() && !tried[p] {
		return p
	}
	var best *place
	for _, p := range c.places {
		if tried[p] || p.gone {
			continue
		}
		if best == nil || better(p, best) {
			best = p
		}
	}
	if best != nil && (c.cl.preferred == nil || !c.cl.preferred.usable()) && len(tried) == 0 {
		// The preferred place failed, or there was none: the best is preferred from here.
		c.cl.preferred = best
	}
	return best
}

// setAside has a place not asked while another serves, until the client's next look.
func (c *Client) setAside(p *place) {
	c.mu.Lock()
	p.aside = true
	c.mu.Unlock()
}

// down is told that a connection to a node of a cluster ended under a request, by the node's
// doing and not by the program's: the node is taken to be gone. It is set aside, and what
// waits at it is closed, so that the next request is not sent on a connection to a node that
// is no longer there. Against a Server nothing is done: there is nowhere else to go.
func (c *Client) down(p *place) {
	c.mu.Lock()
	if p == nil || !c.cl.met || len(c.cl.id) == 0 {
		c.mu.Unlock()
		return
	}
	p.aside = true
	idle := p.idle
	p.idle = nil
	c.mu.Unlock()
	for _, cn := range idle {
		_ = cn.nc.Close()
	}
}

// doubt is told that a node answered neither a request nor, in the moment it was given, the
// program's word to stop it. That is how a node that is gone looks, and also a node that
// waits for another: the node is not set aside on it, but what waits at it is closed, so that
// the next request makes a new session there, in a part of its time, and finds out.
func (c *Client) doubt(p *place) {
	c.mu.Lock()
	if p == nil || !c.cl.met || len(c.cl.id) == 0 {
		c.mu.Unlock()
		return
	}
	idle := p.idle
	p.idle = nil
	c.mu.Unlock()
	for _, cn := range idle {
		_ = cn.nc.Close()
	}
}

// elsewhere says an error of a request is one after which the client asks another node: the
// node cannot answer as freshly as was asked, or reaches no majority. A request that only
// reads goes elsewhere whatever the error says of doing again; anything else only where the
// node said the request may be sent again (doc/protocol.md, "A cluster").
func elsewhere(err error, safe bool) bool {
	var said *ServerError
	if !errors.As(err, &said) || (said.Code != wire.CodeNotFresh && said.Code != wire.CodeNoMajority) {
		return false
	}
	return safe || said.again == wire.AgainRequest
}

// welcomed takes what a welcome says of a cluster: which it is, the node's name, the list of
// nodes, the entry of the cluster's own group, labels that are ended, that the node drains.
// It refuses a welcome of another cluster or generation than the client first met.
func (c *Client) welcomed(cn *conn) error {
	w := &cn.welcome
	c.mu.Lock()
	cl := &c.cl
	switch {
	case len(w.Cluster) == 0 && len(c.places) > 1 && (!cl.met || len(cl.id) == 0):
		// Nothing tells two Servers apart: several addresses that lead to Servers would be
		// taken for one, and a program would read at one what it wrote at the other.
		err := fmt.Errorf("syngodrv: %s is a Server, and a Server has one address: %d were given", cn.at.addr.address, len(c.places))
		c.mu.Unlock()
		return err
	case !cl.met:
		cl.met, cl.id, cl.generation, cl.number = true, bytes.Clone(w.Cluster), bytes.Clone(w.Generation), w.GenerationNumber
	case !bytes.Equal(cl.id, w.Cluster) || !bytes.Equal(cl.generation, w.Generation):
		err := c.otherCluster(cn.at, w)
		c.mu.Unlock()
		return err
	}
	if len(w.Cluster) == 0 {
		c.mu.Unlock()
		return nil
	}
	p := cn.at
	p.leaving = w.Draining
	var closing []*conn
	if w.NodeName != "" && p.name != w.NodeName {
		p.name = w.NodeName
		closing = c.oneOfAName(p)
	}
	c.mu.Unlock()
	for _, old := range closing {
		_ = old.nc.Close()
	}
	if err := c.pos.merge(w.Position); err != nil {
		return fmt.Errorf("%w: %w", ErrProtocol, err)
	}
	c.pos.letGo(w.Ended...)
	c.listed(cn, &w.Nodes)
	c.loop(time.Duration(w.IdleSeconds) * time.Second)
	return nil
}

// otherCluster is the error of a welcome that is not of the cluster the client holds to,
// naming both. Called with the client's lock held.
func (c *Client) otherCluster(p *place, w *wire.Welcome) error {
	name := func(id, generation []byte, number uint64) string {
		if len(id) == 0 {
			return "a Server, which is no cluster"
		}
		return fmt.Sprintf("cluster %x, generation %d (%x)", id, number, generation)
	}
	return fmt.Errorf("%w: %s is %s, and this client holds to %s", ErrOtherCluster, p.addr.address,
		name(w.Cluster, w.Generation, w.GenerationNumber), name(c.cl.id, c.cl.generation, c.cl.number))
}

// oneOfAName keeps one place for a node's name: the place that was just named is the one the
// node answered at, and another place of that name, learned from the list before the client
// knew whom its address leads to, gives way to it. Called with the client's lock held; what
// waited at the place that gives way is the caller's to close, once the lock is given back.
func (c *Client) oneOfAName(named *place) (closing []*conn) {
	kept := c.places[:0]
	for _, p := range c.places {
		if p != named && p.name == named.name && !p.given {
			p.gone = true
			closing, p.idle = append(closing, p.idle...), nil
			if c.cl.preferred == p {
				c.cl.preferred = named
			}
			continue
		}
		kept = append(kept, p)
	}
	c.places = kept
	return closing
}

// listed takes a list of nodes a node gave, in a welcome or as the answer to Nodes: the list
// of the largest revision is kept. A revision that came without its list is asked for, of
// the node that told of it, on the connection it came on.
func (c *Client) listed(via *conn, list *wire.NodeList) {
	var closing []*conn
	defer func() {
		for _, cn := range closing {
			_ = cn.nc.Close()
		}
	}()
	c.mu.Lock()
	defer c.mu.Unlock()
	cl := &c.cl
	if list.Revision <= cl.revision {
		return
	}
	if len(list.Nodes) == 0 {
		via.later = true
		return
	}
	cl.revision = list.Revision
	if cl.site == "" {
		// The site this client is in: the one whose site addresses hold the address it dialled.
		dialled := hostOf(via.nc.RemoteAddr())
		for _, n := range list.Nodes {
			for _, s := range n.Sites {
				for _, a := range s.Addresses {
					if _, host := hostPort(a); host == dialled && dialled != "" {
						cl.site = s.Name
					}
				}
			}
		}
	}
	named := map[*place]bool{}
	for _, n := range list.Nodes {
		stated, near := n.Address, false
		if cl.site != "" {
			for _, s := range n.Sites {
				if s.Name == cl.site && len(s.Addresses) > 0 {
					stated, near = s.Addresses[0], true
				}
			}
		}
		if stated == "" {
			continue
		}
		hostport, host := hostPort(stated)
		var at *place
		for _, p := range c.places {
			if n.Name != "" && p.name == n.Name {
				at = p
				break
			}
		}
		if at == nil {
			for _, p := range c.places {
				if p.name == "" && p.addr.address == hostport {
					at = p
					break
				}
			}
		}
		if at == nil {
			if c.cfg.strict {
				continue
			}
			at = &place{addr: c.places[0].addr}
			c.places = append(c.places, at)
		}
		at.name, at.gone = n.Name, false
		if via == nil || via.at != at {
			// Of itself a node says whether it drains, in its welcome and beside its answers:
			// the list is believed of the others.
			at.leaving = n.NoSessions
		}
		if !at.given {
			at.addr.address, at.addr.host, at.near = hostport, host, near
		}
		named[at] = true
	}
	// A learned place the list no longer names is dropped; an address the program gave stays.
	kept := c.places[:0]
	for _, p := range c.places {
		if !p.given && !named[p] {
			p.gone = true
			closing, p.idle = append(closing, p.idle...), nil
			if cl.preferred == p {
				cl.preferred = nil
			}
			continue
		}
		kept = append(kept, p)
	}
	c.places = kept
}

// hostOf is the host of an address of a connection, without its port.
func hostOf(a net.Addr) string {
	if a == nil {
		return ""
	}
	host, _, err := net.SplitHostPort(a.String())
	if err != nil {
		return ""
	}
	return host
}

// told takes what a node said beside an answer: entries to merge into the position, labels
// that are ended, that the node drains, a later list of nodes; and, of an error, the entry
// that was lost. Bytes that are no position end the session after this answer, and the node
// is set aside: what the answer itself says stands.
func (c *Client) told(cn *conn) {
	r := &cn.resp
	lost := r.Result == wire.ResultError && r.Error.Code == wire.CodePositionLost
	if r.Position == nil && r.NodesRevision == 0 && !r.Draining && r.Ended == nil && !lost {
		return
	}
	if err := c.pos.merge(r.Position); err != nil {
		cn.broken = true
		c.setAside(cn.at)
	}
	c.pos.letGo(r.Ended...)
	if lost {
		c.pos.lost(r.Error.Lost.Position)
	}
	c.mu.Lock()
	if r.Draining {
		cn.at.leaving = true
	}
	if r.NodesRevision > c.cl.revision {
		// The node that tells of a later list has it: it is asked on this connection, by
		// whoever has the connection, once its request is done (Client.do).
		cn.later = true
	}
	c.mu.Unlock()
}

// nodes asks a node for the list on a connection the caller has, and takes it. A Server
// answers that it does not know the request, which is no error here.
func (c *Client) nodes(ctx context.Context, cn *conn) error {
	cn.begin("").Op = wire.OpNodes
	began := time.Now()
	err := cn.exchange(ctx)
	if err != nil {
		if errors.Is(err, ErrUnsupported) {
			return nil
		}
		return err
	}
	took := time.Since(began)
	c.mu.Lock()
	cn.at.measured(took)
	c.mu.Unlock()
	cn.later = false
	c.listed(cn, &cn.resp.Nodes)
	return nil
}

// loop starts the client's own look at its nodes, once, when a node of a cluster welcomed it:
// at half the idle time the welcome states, while the program sends nothing, it asks one node
// for the list, so that a client that is silent still learns of a change; and at every turn
// it tries again the places it had set aside, measures one other node, and prefers the best.
// A welcome that states no idle time gives no pace: the client then learns of changes from
// the answers alone.
func (c *Client) loop(idle time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.cl.looping || c.closed || idle <= 0 {
		return
	}
	c.cl.looping, c.cl.stop = true, make(chan struct{})
	go c.look(idle/2, c.cl.stop)
}

func (c *Client) look(every time.Duration, stop chan struct{}) {
	tick := time.NewTicker(every)
	defer tick.Stop()
	for {
		select {
		case <-stop:
			return
		case <-tick.C:
		}
		select {
		case <-stop:
			// Closed while the last turn ran: both were ready.
			return
		default:
		}
		c.turn(every)
	}
}

// turn is one look of the loop, which has the time between two looks: half of it to ask for
// the list, half to try places.
func (c *Client) turn(every time.Duration) {
	// Not while the client changes its own password: a login made now would be of the old one.
	gate, pass := context.WithTimeout(context.Background(), every)
	err := c.changing.pass(gate)
	pass()
	if err != nil {
		return
	}
	defer c.changing.passed()
	// A place that was set aside is tried again, and is asked again only once it answered: a
	// node that is gone stays aside for as long as it is, whatever was measured of it while
	// it lived. One other node is tried at each turn, in turn, and is set aside when it does
	// not answer.
	c.mu.Lock()
	var try []*place
	for _, p := range c.places {
		if p.aside && !p.gone {
			try = append(try, p)
		}
	}
	if n := len(c.places); n > 1 {
		for range n {
			c.cl.turn = (c.cl.turn + 1) % n
			if p := c.places[c.cl.turn]; p != c.cl.preferred && !p.aside {
				try = append(try, p)
				break
			}
		}
	}
	c.mu.Unlock()
	if c.sent.Swap(0) == 0 {
		// The program sent nothing since the last look. On one session, at the node asked
		// first: the list, and with it a measure of the way. What the loop itself asks is not
		// counted as the program's.
		ctx, cancel := context.WithTimeout(context.Background(), every/2)
		if cn, err := c.take(ctx); err == nil {
			cn.unseen = true
			if c.nodes(ctx, cn) != nil {
				cn.broken = true
			}
			cn.unseen = false
			c.give(cn)
		}
		cancel()
	}
	// A connection made for the trial alone: making it measures the way. Each place has its
	// own part of the time, the same for each, so that one that answers nothing takes no
	// other's and is judged by its own.
	answered := map[*place]bool{}
	for _, p := range try {
		ctx, cancel := context.WithTimeout(context.Background(), every/2/time.Duration(len(try)))
		cn, err := c.dialAt(ctx, p)
		cancel()
		c.mu.Lock()
		p.aside = err != nil
		c.mu.Unlock()
		if err == nil {
			answered[p] = true
			c.park(cn)
		}
	}
	// The best place is preferred from here, of the one asked first until now and those that
	// answered in this turn: a place is never preferred for what was measured of it at
	// another time. Where none of them serves, the best of all is taken, as a request would.
	// What waits at the others is closed: a program that sends nothing keeps its sessions at
	// one node.
	c.mu.Lock()
	best := c.cl.preferred
	if best != nil && (!best.usable() || !slices.Contains(c.places, best)) {
		best = nil
	}
	for _, p := range c.places {
		if answered[p] && (best == nil || better(p, best)) {
			best = p
		}
	}
	if best == nil {
		for _, p := range c.places {
			if best == nil || better(p, best) {
				best = p
			}
		}
	}
	var closing []*conn
	if best != nil {
		c.cl.preferred = best
		for _, p := range c.places {
			if p != best {
				closing, p.idle = append(closing, p.idle...), nil
			}
		}
	}
	c.mu.Unlock()
	for _, cn := range closing {
		_ = cn.nc.Close()
	}
}

// How a dial that failed is to be taken.
const (
	// theirs: the failure is of what the program said (its login, its cluster), or the
	// program's own time ended: it is the program's to see.
	theirs = iota
	// gone: the failure is the node's. Nobody answered in the place's part of the time, or
	// the node refused the hello because it is behind, cut off or stopping. The place is set
	// aside and another is asked.
	gone
	// busy: the node is there and had no turn for the login within the place's part of the
	// time. Another is asked, and the place is not set aside.
	busy
)

// reach makes a connection to a place. While another place is left that could serve as
// well, the place is given half of the time the caller has left and not all of it, so that a
// node that answers nothing (a machine without power, a cut cable, a firewall that drops)
// costs a part of a request's time and the next is asked. how says how a failure is to be
// taken.
func (c *Client) reach(ctx context.Context, p *place, another bool) (cn *conn, err error, how int) {
	within := ctx
	if another {
		whole := welcomeBy
		if by, ok := ctx.Deadline(); ok {
			whole = time.Until(by)
		}
		var cancel context.CancelFunc
		within, cancel = context.WithTimeout(ctx, whole/2)
		defer cancel()
	}
	if cn, err = c.dialAt(within, p); err == nil {
		return cn, nil, theirs
	}
	if ctx.Err() != nil {
		// The program's own time ended, or the program gave up: nothing is said of the node.
		return nil, err, theirs
	}
	var said *ServerError
	switch answered := errors.As(err, &said); {
	case answered && said.Code == wire.CodeBusy:
		return nil, err, busy
	case answered && (said.Code == wire.CodeNotFresh || said.Code == wire.CodeNoMajority):
		return nil, err, gone
	case errors.Is(err, ErrConnection), within.Err() != nil:
		return nil, err, gone
	}
	return nil, err, theirs
}

// leaves says a place said that it drains while another, not tried for the request, serves:
// a node that drains is asked nothing new while another serves.
func (c *Client) leaves(tried map[*place]bool, p *place) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	if !p.leaving {
		return false
	}
	for _, o := range c.places {
		if o != p && !tried[o] && o.usable() {
			return true
		}
	}
	return false
}

// another says a place is left, beside the one about to be asked, that was not tried for the
// request and could serve as well: beside a place that serves, one that serves; beside a
// place that was set aside or is leaving, any.
func (c *Client) another(tried map[*place]bool, p *place) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	for _, o := range c.places {
		if o != p && !tried[o] && !o.gone && (o.usable() || !p.usable()) {
			return true
		}
	}
	return false
}
