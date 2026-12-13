package syngodrv

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"net"
	"net/url"
	"os"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/syngodb/syngo"
	"github.com/syngodb/syngodrv/wire"
)

// Version is the version of the driver, which it tells the server for its log.
const Version = "0.1.0"

// DefaultPort is the port a server listens on when its configuration names none.
const DefaultPort = "31415"

// What a server says that the embedded library never does. The errors of the public package
// (syngo.ErrNotFound and the others) come back as themselves.
var (
	// ErrConnection is returned when the server could not be reached, or the connection to it
	// was lost before anything was asked of it.
	ErrConnection = errors.New("syngodrv: no connection to the server")
	// ErrUnauthenticated is returned when the server refuses the login, or the user of the
	// connection is no longer one.
	ErrUnauthenticated = errors.New("syngodrv: the server refused the login")
	// ErrForbidden is returned for what the role of the user does not allow.
	ErrForbidden = errors.New("syngodrv: the role of the user does not allow this")
	// ErrNoDatabase is returned for the name of no database of the server.
	ErrNoDatabase = errors.New("syngodrv: no database of that name")
	// ErrStale is returned for what a request stood on and is no longer there: a page token of
	// data that was replaced, an answer the server gave up, a transaction of a database that
	// was dropped.
	ErrStale = errors.New("syngodrv: what the request stood on is no longer there")
	// ErrUnsupported is returned for what the server does not know how to do.
	ErrUnsupported = errors.New("syngodrv: the server does not know this request")
	// ErrProtocol is returned when the server and the driver do not understand each other.
	ErrProtocol = errors.New("syngodrv: not the protocol")
	// ErrServer is returned when the server failed to serve a request; its log says more.
	ErrServer = errors.New("syngodrv: the server failed")
	// ErrNoUser is returned for the name of no user of the server.
	ErrNoUser = errors.New("syngodrv: no user of that name")
	// ErrLastAdmin is returned for a change that would leave the server without an
	// administrator.
	ErrLastAdmin = errors.New("syngodrv: the server would be left without an administrator")
	// ErrNoIdentity is returned for the name of no identity of the server.
	ErrNoIdentity = errors.New("syngodrv: no identity of that name")
)

// ServerError is an error only a server reports: what it said, which of the errors above it
// is, and the number of its code in the protocol.
type ServerError struct {
	Message string
	// Code is the number the protocol gives the error (the constants Code... of package
	// wire). A server of a later release may say a code this driver has no name for: the
	// error is then ErrServer, and the number is what tells it from another.
	Code uint32
	of   error
	// again is what the node said may be done again after the error (wire.AgainRequest,
	// wire.AgainFunction), for a cluster.
	again uint32
}

// Error is what the server said.
func (e *ServerError) Error() string { return "syngodrv: " + e.Message }

// Unwrap is the error of this package the server's error is.
func (e *ServerError) Unwrap() error { return e.of }

// errorOf is the Go error an error of the server stands for.
func errorOf(e *wire.Error) error {
	if err := e.Err(); err != nil {
		return err
	}
	of := ErrServer
	switch e.Code {
	case wire.CodeUnauthenticated:
		of = ErrUnauthenticated
	case wire.CodeForbidden:
		of = ErrForbidden
	case wire.CodeNoDatabase:
		of = ErrNoDatabase
	case wire.CodeStale:
		of = ErrStale
	case wire.CodeUnsupported:
		of = ErrUnsupported
	case wire.CodeProtocol:
		of = ErrProtocol
	case wire.CodeNoUser:
		of = ErrNoUser
	case wire.CodeLastAdmin:
		of = ErrLastAdmin
	case wire.CodeNoIdentity:
		of = ErrNoIdentity
	case wire.CodeNoKept:
		of = ErrNoKept
	case wire.CodeNoSpace:
		of = ErrNoSpace
	case wire.CodeBackup:
		of = ErrBackup
	case wire.CodePassphrase:
		of = ErrPassphrase
	case wire.CodeBusy:
		// Only a login is answered so for good, and only once the caller's time has ended:
		// until then it is asked again (see dial). The server had no turn for it.
		of = ErrConnection
	case wire.CodeNotFresh:
		of = ErrNotFresh
	case wire.CodeNoMajority:
		of = ErrNoMajority
	case wire.CodeNotComplete:
		of = ErrNotComplete
	case wire.CodeClocksDisagree:
		of = ErrClocksDisagree
	case wire.CodePositionUnknown:
		of = ErrPositionUnknown
	case wire.CodePositionLost:
		of = ErrPositionLost
	}
	return &ServerError{Message: e.Message, Code: e.Code, of: of, again: e.Again}
}

// Option configures a client at Connect, or a database handle at Open. Both open well with a
// login and nothing else.
type Option func(*config)

type config struct {
	// dial makes a connection, when the client does not dial its address itself: see Through.
	dial           func(ctx context.Context) (net.Conn, error)
	user, password string
	hasLogin       bool
	tls            *tls.Config
	unverified     bool
	// certFile and keyFile are the certificate the client shows and its key, and authority the
	// file of the authority the server is checked against: see Certificate and Authority.
	certFile, keyFile, authority string
	pool                         int
	program                      string
	// message is the longest message the client takes or sends, when the program says one:
	// see MaxMessage.
	message int64
	// strict says the client holds to the addresses it was given: see Strict.
	strict bool
}

// Login is the user and the password the client logs in with. They are given here and never in
// an address, so that an address can be shown and logged.
func Login(user, password string) Option {
	return func(c *config) { c.user, c.password, c.hasLogin = user, password, true }
}

// TLS gives the rules the connections of a syngodbs:// address are made by: the authorities the
// server's certificate is checked against, a certificate of the client's own. Without it the
// certificate of the server is checked against the authorities of the machine.
func TLS(rules *tls.Config) Option { return func(c *config) { c.tls = rules } }

// Certificate is the certificate the client shows the server, and its key, in their files in
// PEM: what "syngod cert client" makes. A server that takes the certificates of clients knows
// the client by it, and the client then gives no Login: its certificate is who it is.
func Certificate(certFile, keyFile string) Option {
	return func(c *config) { c.certFile, c.keyFile = certFile, keyFile }
}

// Authority is the file, in PEM, of the authority the server's certificate is checked against,
// and no other: the certificate of the deployment's authority, as "syngod cert ensure" makes
// it. Without it the certificate of the server is checked against the authorities of the
// machine, which do not know a deployment's own.
func Authority(file string) Option { return func(c *config) { c.authority = file } }

// CertificateNotVerified makes the client take whatever certificate the server shows: the
// connection is encrypted, and nothing says who is at the other end. It is for a server on the
// same machine that signed its own certificate, and is what ?insecure=true says in an address.
func CertificateNotVerified() Option { return func(c *config) { c.unverified = true } }

// Connections is the most connections the client keeps: as many requests can be under way at
// once, and one more waits for a connection to be free. The default is four for each processor,
// and at least 16.
func Connections(n int) Option { return func(c *config) { c.pool = n } }

// MaxMessage is the longest message, in bytes, the client takes from the server or sends to
// it, where the server allows as much: a gibibyte unless this says otherwise. A server says in
// its welcome how long a message may be, which follows the largest document it stores; the
// client holds itself to the smaller of the two, so that a peer that is no honest server
// cannot have it take memory without bound. It is raised for a server that stores documents
// larger than a gibibyte. It is never less than a megabyte, whatever is said here: what the
// client sends in parts (an import, a restore, documents stored together) is cut for that.
func MaxMessage(bytes int64) Option { return func(c *config) { c.message = bytes } }

// Program names the program to the server, for its log.
func Program(name string) Option { return func(c *config) { c.program = name } }

// Through has the connections of the client made by a function, in the place of dialing its
// address: for a tunnel, for a proxy, or for a server that runs in the same process. The address
// still says what is spoken over what the function returns: TLS, or not. The function is called
// each time the client needs one more connection, and what it returns is the client's to close.
func Through(dial func(ctx context.Context) (net.Conn, error)) Option {
	return func(c *config) { c.dial = dial }
}

// address is where a server is, as the address a program gave says it.
type address struct {
	network, address string
	host             string
	database         string
	// secure says the connection is made with TLS, and insecure that whatever certificate the
	// server shows is taken.
	secure, insecure bool
	// others are the further addresses of one that names several nodes of a cluster, and
	// strict says the address asks the client to hold to those it names (see Strict).
	others []address
	strict bool
}

// said is an address as an error names it: as it was given, but for what may be a password.
// What stands before an @ is a user and a password to whoever wrote it, however the address
// reads, and so may be what follows a question mark: neither is repeated by an error.
func said(text string) string {
	if strings.Contains(text, "@") {
		return "the address (not repeated here: it holds an @, and what stands before one may be a password)"
	}
	// Nor what follows a question mark: it is where the addresses of other databases carry
	// a password.
	if at := strings.IndexByte(text, '?'); at >= 0 {
		return strconv.Quote(text[:at]+"?") + " (what follows the question mark is not repeated here)"
	}
	return strconv.Quote(text)
}

// parse reads an address:
//
//	syngodbs://host[:port][/database][?insecure=true]   TCP with TLS
//	syngodb://host[:port][/database]                    TCP without
//	syngodb+unix:///path/to/socket[?database=name]      the Unix socket of the same machine
//
// Several nodes of a cluster are named in one address, separated by commas, each with its own
// port or the default: syngodbs://a.example,b.example:31416,c.example/database. One is enough:
// a cluster's node tells the client of the others. ?strict=true holds the client to the nodes
// the address names (see Strict).
//
// On Windows the path of a socket is written as in the address of any file, with its drive after
// the third stroke: syngodb+unix:///C:/path/to/socket.
func parse(text string) (address, error) {
	if at := strings.Index(text, "://"); at > 0 && strings.HasPrefix(text, "syngodb") && !strings.HasPrefix(text, "syngodb+") && !strings.Contains(text, "@") {
		rest := text[at+3:]
		end := strings.IndexAny(rest, "/?#")
		if end < 0 {
			end = len(rest)
		}
		if hosts := strings.Split(rest[:end], ","); len(hosts) > 1 {
			var where address
			for i, host := range hosts {
				one, err := parse(text[:at+3] + host + rest[end:])
				if err != nil {
					return address{}, fmt.Errorf("syngodrv: %s names several nodes, and what stands between two commas is not host[:port]", said(text))
				}
				if i == 0 {
					where = one
				} else {
					where.others = append(where.others, one)
				}
			}
			return where, nil
		}
	}
	u, err := url.Parse(text)
	if err != nil {
		// Neither the address nor what the parser says of it is repeated: the parser names
		// the part it stumbled on, which is the password when a sign in the password is what
		// it stumbled on.
		return address{}, fmt.Errorf("syngodrv: %s cannot be read as an address", said(text))
	}
	if u.User != nil {
		return address{}, fmt.Errorf("syngodrv: the address %q names a user: the user and the password are given with Login, never in an address", u.Redacted())
	}
	query := u.Query()
	switch u.Scheme {
	case "syngodb", "syngodbs":
		where := address{network: "tcp", host: u.Hostname(), database: strings.TrimPrefix(u.Path, "/"), secure: u.Scheme == "syngodbs"}
		for name, values := range query {
			if (name != "insecure" && name != "strict") || len(values) != 1 || (values[0] != "true" && values[0] != "false") {
				return address{}, fmt.Errorf("syngodrv: %s: all that may follow the question mark is insecure=true and strict=true", said(text))
			}
			if name == "strict" {
				where.strict = values[0] == "true"
			} else {
				where.insecure = values[0] == "true"
			}
		}
		switch {
		case where.host == "" || u.Fragment != "":
			return address{}, fmt.Errorf("syngodrv: %s is not %s://host[:port][/database]", said(text), u.Scheme)
		case where.insecure && !where.secure:
			return address{}, fmt.Errorf("syngodrv: %s asks for no TLS (syngodb://) and says a certificate need not be checked: there is none to check", said(text))
		}
		port := u.Port()
		if port == "" {
			port = DefaultPort
		}
		where.address = net.JoinHostPort(where.host, port)
		return where, nil
	case "syngodb+unix":
		if u.Host != "" || u.Path == "" || u.Fragment != "" || len(query) > 1 || (len(query) == 1 && !query.Has("database")) {
			return address{}, fmt.Errorf("syngodrv: %s is not syngodb+unix:///path/to/socket[?database=name]", said(text))
		}
		return address{network: "unix", address: socketPath(u.Path, runtime.GOOS == "windows"), database: query.Get("database")}, nil
	}
	return address{}, fmt.Errorf("syngodrv: %s begins with none of syngodbs://, syngodb:// and syngodb+unix://", said(text))
}

// Client is a server, as a program sees it: the databases of the server are reached through it,
// and made and dropped with it. It keeps a pool of connections that all of them share, and is
// safe for use by any number of goroutines.
type Client struct {
	addr address
	cfg  config
	tls  *tls.Config

	mu sync.Mutex
	// places are the nodes the client may ask: those of its address, and for a cluster those
	// its nodes told of. The connections that wait to be used wait at their place.
	places []*place
	// cl is what the client holds of the cluster it met, and pos what it was told of the
	// cluster's order, which it sends with every request (see cluster.go, position.go).
	cl  cluster
	pos *position
	// sent counts the requests sent since the loop last looked: a client that sends nothing
	// asks for the list of nodes by itself.
	sent atomic.Uint64
	// named says the program's TLS rules name the server themselves: no place's host is put
	// in their stead.
	named  bool
	closed bool
	// epoch counts the passwords the client has logged in with: a connection that came in with
	// one before the last is not used again (see newPassword).
	epoch uint64
	// ticket is what a welcome gave a connection that logged in with the password of the
	// epoch ticketOf (see ticketed).
	ticket   string
	ticketOf uint64
	// changing is held, for writing, by the request that gives the client's own user another
	// password, and for reading by every other request while it is under way: the password
	// is changed when nothing else of the client is on its way to the server, so that no
	// request meets a session the server has just ended.
	changing gate
	// slots has room for as many connections as the client may keep: whoever wants one takes a
	// place first, and gives it back with the connection.
	slots chan struct{}
	// message is the most one message may hold, as the server said when a connection was made.
	message atomic.Uint64
}

// room is how much of one message the documents of a PutMany may take.
func (c *Client) room() int {
	return int(min(max(c.message.Load(), 128<<10)-64<<10, 1<<30))
}

// socketPath is the path of a socket as the system takes it, from the path of an address. On
// Windows the stroke that stands before the drive goes, and the others are turned.
func socketPath(path string, windows bool) string {
	if !windows {
		return path
	}
	if len(path) >= 3 && path[0] == '/' && path[2] == ':' && (path[1]|0x20 >= 'a' && path[1]|0x20 <= 'z') {
		path = path[1:]
	}
	return strings.ReplaceAll(path, "/", `\`)
}

// Connect makes a client of the server at an address:
//
//	syngodbs://host:port            TCP with TLS, the certificate of the server checked
//	syngodbs://host                 the same, on port 31415
//	syngodbs://host?insecure=true   the same, whatever certificate the server shows
//	syngodb://host:port             TCP without TLS, which a server takes from its own machine only
//	syngodb+unix:///path/to/sock    the Unix socket of a server on the same machine
//	syngodb+unix:///C:/path/to/sock the same on Windows
//
// These are the addresses SyngoDB Server 6 took: an address written for it still says where the
// server is.
//
// One connection is made at once, so that an address or a login that is wrong is known here and
// not at the first request.
func Connect(ctx context.Context, addr string, options ...Option) (*Client, error) {
	where, err := parse(addr)
	if err != nil {
		return nil, err
	}
	if where.database != "" {
		return nil, fmt.Errorf("syngodrv: %s names a database, which Open takes; a client is of the whole server", said(addr))
	}
	return connect(ctx, where, options)
}

func connect(ctx context.Context, where address, options []Option) (*Client, error) {
	c := &Client{addr: where, pos: newPosition()}
	for _, option := range options {
		if option != nil {
			option(&c.cfg)
		}
	}
	c.cfg.strict = c.cfg.strict || where.strict
	c.places = []*place{{addr: where, given: true}}
	for _, other := range where.others {
		c.places = append(c.places, &place{addr: other, given: true})
	}
	c.places[0].addr.others = nil
	if c.cfg.pool <= 0 {
		c.cfg.pool = max(16, 4*runtime.GOMAXPROCS(0))
	}
	c.slots = make(chan struct{}, c.cfg.pool)
	if where.secure {
		if c.tls = c.cfg.tls.Clone(); c.tls == nil {
			c.tls = &tls.Config{}
		}
		if c.named = c.tls.ServerName != ""; !c.named {
			c.tls.ServerName = where.host
		}
		if c.cfg.certFile != "" {
			pair, err := tls.LoadX509KeyPair(c.cfg.certFile, c.cfg.keyFile)
			if err != nil {
				return nil, fmt.Errorf("syngodrv: the certificate of the client: %w", err)
			}
			c.tls.Certificates = append(c.tls.Certificates, pair)
		}
		if c.cfg.authority != "" {
			text, err := os.ReadFile(c.cfg.authority)
			if err != nil {
				return nil, fmt.Errorf("syngodrv: the authority: %w", err)
			}
			pool := x509.NewCertPool()
			if !pool.AppendCertsFromPEM(text) {
				return nil, fmt.Errorf("syngodrv: the authority: %s holds no certificate in PEM", c.cfg.authority)
			}
			c.tls.RootCAs = pool
		}
		if c.cfg.unverified || where.insecure {
			c.tls.InsecureSkipVerify = true
		}
		c.tls.NextProtos = []string{alpn}
		if c.tls.MinVersion < tls.VersionTLS12 {
			c.tls.MinVersion = tls.VersionTLS12
		}
	}
	cn, err := c.take(ctx)
	if err != nil {
		return nil, err
	}
	first := cn.at
	c.give(cn)
	// Given several addresses, the client asks two before it serves: two nodes that are of
	// two clusters, or of two generations of one, are refused here and not found out later.
	// A second that cannot be reached holds nothing up: one node serves.
	for _, p := range c.given() {
		if p == first || c.isAside(p) {
			// The node that welcomed the client, and one that was asked before it and did not.
			continue
		}
		// Half of the time that is left: a second that answers nothing does not take the
		// program's whole time.
		second, err, how := c.reach(ctx, p, true)
		if err == nil {
			c.park(second)
			break
		}
		switch how {
		case theirs:
			_ = c.Close()
			return nil, err
		case gone:
			c.setAside(p)
		}
	}
	return c, nil
}

// isAside says a place is set aside.
func (c *Client) isAside(p *place) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return p.aside
}

// given are the places of the addresses the program gave.
func (c *Client) given() []*place {
	c.mu.Lock()
	defer c.mu.Unlock()
	var out []*place
	for _, p := range c.places {
		if p.given {
			out = append(out, p)
		}
	}
	return out
}

// trusted is how long a connection may have waited in the pool and still be handed a write
// without being asked first whether it is still there: asking costs a call to the system.
const trusted = time.Second

// take takes a connection out of the pool, making one when none is idle.
func (c *Client) take(ctx context.Context) (*conn, error) {
	select {
	case c.slots <- struct{}{}:
	default:
		select {
		case c.slots <- struct{}{}:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	c.mu.Lock()
	closed := c.closed
	c.mu.Unlock()
	if closed {
		<-c.slots
		return nil, syngo.ErrClosed
	}
	cn, err := c.from(ctx, nil, false)
	if err != nil {
		<-c.slots
		return nil, err
	}
	return cn, nil
}

// from gives a connection to the best place that was not tried yet for the request: one that
// waits there, unless only a new one will do (made), or a new one. A place that cannot be
// reached, or that refuses the hello because it is behind, cut off or stopping, is set aside
// and the next is asked: the program sees an error only when no place answers, or when a node
// refuses what the program itself said (its login, its cluster).
func (c *Client) from(ctx context.Context, tried map[*place]bool, made bool) (*conn, error) {
	var last error
	for {
		p := c.pick(tried)
		if p == nil {
			if last == nil {
				last = fmt.Errorf("%w: every node was asked", ErrConnection)
			}
			return nil, last
		}
		if !made {
			if cn := c.pooled(p, time.Now()); cn != nil {
				if cn.later {
					// The node told of a later list on this connection while a transaction
					// or an answer held it: it is asked for before anything else.
					if c.nodes(ctx, cn) != nil {
						cn.close()
						continue
					}
				}
				return cn, nil
			}
		}
		cn, err, how := c.reach(ctx, p, c.another(tried, p))
		if err == nil {
			if c.leaves(tried, p) {
				// Its welcome said that the node drains, and another place serves: the
				// session is ended, and the other is asked. The place is not counted as
				// tried: it is asked again when the other does not answer.
				cn.close()
				continue
			}
			return cn, nil
		}
		switch how {
		case theirs:
			if errors.Is(err, ErrOtherCluster) {
				// The program is shown where the address leads, and the client does not stay
				// there: the place is asked again only when no other serves.
				c.setAside(p)
			}
			return nil, err
		case gone:
			c.setAside(p)
		}
		if tried == nil {
			tried = map[*place]bool{}
		}
		tried[p], last = true, err
	}
}

// pooled takes out of the pool a connection that can be used, or returns nil when the pool
// holds none. The connection used last is taken first: it is the one most surely alive. One
// the server may be about to close for its silence is not trusted with a request, and one that
// came in with a password the client has changed since is closed by the server, or about to
// be: both are closed here, and the next is looked at.
func (c *Client) pooled(p *place, now time.Time) *conn {
	for {
		c.mu.Lock()
		n := len(p.idle)
		if n == 0 {
			c.mu.Unlock()
			return nil
		}
		cn := p.idle[n-1]
		p.idle[n-1] = nil
		p.idle = p.idle[:n-1]
		epoch := c.epoch
		c.mu.Unlock()
		if limit := time.Duration(cn.welcome.IdleSeconds) * time.Second; cn.epoch != epoch || (limit > 0 && now.Sub(cn.used) > limit-limit/4) {
			cn.close()
			continue
		}
		cn.fresh, cn.waited = false, now.Sub(cn.used)
		return cn
	}
}

// again makes a new connection in the place of one that failed, which is closed.
func (c *Client) again(ctx context.Context, failed *conn) (*conn, error) {
	failed.close()
	// A new connection, never another that waited: what waits may be as dead as the one that
	// failed, and a request is sent once more only on a connection that is known to be alive.
	cn, err := c.from(ctx, nil, true)
	if err != nil {
		<-c.slots
		return nil, err
	}
	return cn, nil
}

// other gives a connection to another place than those tried, in the place of one whose node
// said to go elsewhere, which goes back to wait and is set aside.
func (c *Client) other(ctx context.Context, was *conn, tried map[*place]bool) (*conn, error) {
	tried[was.at] = true
	c.setAside(was.at)
	c.park(was)
	cn, err := c.from(ctx, tried, false)
	if err != nil {
		<-c.slots
		return nil, err
	}
	return cn, nil
}

// more says a place is left that was not tried for the request.
func (c *Client) more(tried map[*place]bool) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	for _, p := range c.places {
		if !tried[p] && !p.gone {
			return true
		}
	}
	return false
}

// give puts a connection back in the pool, or closes it when it is of no further use.
func (c *Client) give(cn *conn) {
	cn.held = false
	if cn.broken {
		_ = cn.nc.Close()
		<-c.slots
		return
	}
	c.park(cn)
	<-c.slots
}

// park has a connection wait at its place, or closes it when it is of no further use: the
// client is closed, the connection came in with a password the client has changed since (the
// server ends such a session), or the cluster no longer names its node.
func (c *Client) park(cn *conn) {
	if cn.broken {
		_ = cn.nc.Close()
		return
	}
	cn.held, cn.used = false, time.Now()
	c.mu.Lock()
	if c.closed || cn.epoch != c.epoch || cn.at.gone {
		c.mu.Unlock()
		_ = cn.nc.Close()
		return
	}
	cn.at.idle = append(cn.at.idle, cn)
	c.mu.Unlock()
}

// waiting takes every connection that waits out of the client. Called with its lock held.
func (c *Client) waiting() (idle []*conn) {
	for _, p := range c.places {
		idle, p.idle = append(idle, p.idle...), nil
	}
	return idle
}

// Close closes the connections of the client. Every later operation, on the client and on the
// databases reached through it, returns syngo.ErrClosed. A transaction that is open, and an
// answer that is still read, keep their connection until they end: it is closed then. One that
// is never ended keeps it until the server ends the transaction and closes the silent session.
func (c *Client) Close() error {
	c.mu.Lock()
	idle := c.waiting()
	if c.cl.looping && !c.closed {
		close(c.cl.stop)
	}
	c.closed = true
	c.mu.Unlock()
	for _, cn := range idle {
		_ = cn.nc.Close()
	}
	return nil
}

// Database returns a handle on the database with that name. It never fails, sends nothing and
// costs nothing: a program may ask for one whenever it needs it. A name that is no database's
// shows at the first request, as ErrNoDatabase.
func (c *Client) Database(name string) *DB { return &DB{client: c, name: name} }

// call sends, on a connection of the pool, the request fill writes, and hands the answer to
// read. A request that asks for nothing to be changed (safe) is sent again when the connection
// it was sent on turns out to be dead.
func (c *Client) call(ctx context.Context, database string, safe bool, fill func(req *wire.Request), read func(resp *wire.Response)) error {
	// Not while the client changes its own password: see newPassword.
	if err := c.changing.pass(ctx); err != nil {
		return err
	}
	defer c.changing.passed()
	return c.do(ctx, database, safe, fill, read)
}

// do is call, for whoever holds the client's password still (see changing).
func (c *Client) do(ctx context.Context, database string, safe bool, fill func(req *wire.Request), read func(resp *wire.Response)) error {
	cn, err := c.take(ctx)
	if err != nil {
		return err
	}
	if !safe && !cn.fresh && cn.waited > trusted && ended(cn.nc) {
		// A connection that ended while it waited: a write is not sent after it.
		if cn, err = c.again(ctx, cn); err != nil {
			return err
		}
	}
	fill(cn.begin(database))
	err = cn.exchange(ctx)
	if err != nil && (!cn.fresh || c.clustered()) && (unsent(err) || (safe && died(err) && ctx.Err() == nil)) {
		// A connection that waited in the pool and is dead, or, in a cluster, a node that
		// died under a session just made: the request never reached the server, or asked for
		// nothing that could have been done twice. Once more, on a new one.
		if cn, err = c.again(ctx, cn); err != nil {
			return err
		}
		fill(cn.begin(database))
		err = cn.exchange(ctx)
	}
	// A node of a cluster that is behind, or cut off from most of it, says so: the request is
	// asked of another node, each once, where it only reads or the node said it may be sent
	// again.
	for tried := map[*place]bool{}; elsewhere(err, safe) && !cn.held; {
		tried[cn.at] = true
		if !c.more(tried) {
			break
		}
		var moved error
		if cn, moved = c.other(ctx, cn, tried); moved != nil {
			return err
		}
		fill(cn.begin(database))
		err = cn.exchange(ctx)
	}
	if err == nil && read != nil {
		read(&cn.resp)
	}
	if err == nil && cn.later {
		// The node told of a later list of nodes: it is asked for here, once, on the
		// connection that told of it.
		cn.later = false
		if c.nodes(ctx, cn) != nil {
			cn.broken = true
		}
	}
	c.give(cn)
	return lost(err, safe)
}

// lost is the error a program is given for a request that failed with its connection.
func lost(err error, safe bool) error {
	switch {
	case err == nil:
		return nil
	case errors.Is(err, errUnsent):
		return fmt.Errorf("%w: %w", ErrConnection, unwrapped(err))
	case errors.Is(err, errUnanswered):
		cause := unwrapped(err)
		if safe {
			if errors.Is(cause, context.Canceled) || errors.Is(cause, context.DeadlineExceeded) {
				return cause
			}
			return fmt.Errorf("%w: %w", ErrConnection, cause)
		}
		// Something was to be written, and nobody says whether it was.
		return fmt.Errorf("%w (%w)", syngo.ErrOutcomeUnknown, cause)
	}
	return err
}

// unwrapped is what an error of a connection wraps: the cause, without the word of this package
// that says at which moment it struck.
func unwrapped(err error) error {
	var off putOffError
	if errors.As(err, &off) {
		return putOffError{unwrapped(off.error), off.said}
	}
	if joined, ok := err.(interface{ Unwrap() []error }); ok {
		if causes := joined.Unwrap(); len(causes) == 2 {
			return causes[1]
		}
	}
	return err
}

// Databases lists the names of the databases of the server, in order.
func (c *Client) Databases(ctx context.Context) (names []string, err error) {
	// A connection writes every request over the one it sent last, and what a request does not
	// say stays as the one before said it. Without the word here, the names asked for after
	// DatabaseList were asked for as that list, which holds none.
	err = c.call(ctx, "", true, func(req *wire.Request) { req.Op, req.Details = wire.OpDatabases, false }, func(resp *wire.Response) {
		names = append([]string(nil), resp.Names...)
	})
	return names, err
}

// EnsureDatabase makes sure the server has a database of that name: it makes one when there is
// none, and changes nothing when there is. A database is made on purpose, never by being named
// in a request for its data: a program asks for the ones it uses at every start, as it declares
// its indexes with EnsureIndex.
func (c *Client) EnsureDatabase(ctx context.Context, name string) error {
	return c.call(ctx, "", false, func(req *wire.Request) { req.Op, req.Name = wire.OpEnsureDatabase, name }, nil)
}

// DropDatabase removes a database with everything in it.
func (c *Client) DropDatabase(ctx context.Context, name string) error {
	return c.call(ctx, "", false, func(req *wire.Request) { req.Op, req.Name = wire.OpDropDatabase, name }, nil)
}

// Ping asks the server whether it is there, on one connection.
func (c *Client) Ping(ctx context.Context) error {
	return c.call(ctx, "", true, func(req *wire.Request) { req.Op = wire.OpPing }, nil)
}
