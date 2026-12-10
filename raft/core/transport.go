package core

import (
	"bufio"
	"encoding/binary"
	"errors"
	"io"
	"log"
	"net"
	"sync"
	"sync/atomic"
	"time"
)

// Transport moves messages between nodes. Send never blocks and may drop a
// message: Raft is designed for a network that loses, delays, duplicates and
// reorders messages, and retries on its own (heartbeats, re-sent appends).
// A Send that blocked on a slow peer would stall the whole node instead.
type Transport interface {
	Send(m Message)
	Recv() <-chan Message
	Close() error
}

const (
	maxFrameSize   = 1 << 30 // refuse frames bigger than 1 GB (a bug or a stray connection); snapshots travel as one frame
	peerQueueSize  = 4096    // messages waiting to be written to one peer
	recvQueueSize  = 8192    // messages waiting for the node's event loop
	dialRetryDelay = 100 * time.Millisecond
)

// TCPTransport sends length-prefixed binary frames over one TCP connection per
// peer. Each peer has its own queue and writer goroutine, so one slow or dead
// peer never delays messages to the others. The writer drains everything that
// is queued and flushes once, which batches small messages into few syscalls.
type TCPTransport struct {
	self   string
	ln     net.Listener
	recvC  chan Message
	peers  map[string]*peerConn
	closed chan struct{}
	wg     sync.WaitGroup

	mu      sync.Mutex
	inbound map[net.Conn]struct{}

	Dropped atomic.Uint64 // messages dropped because a peer's queue was full

	// blocked simulates a network partition for experiments (R3): messages to
	// and from these node IDs are dropped. nil = no partition.
	blocked atomic.Pointer[map[string]bool]
}

// Block drops all Raft traffic to and from the given nodes until Unblock,
// as if the network between them were cut. Clients can still reach this node.
func (t *TCPTransport) Block(ids ...string) {
	m := make(map[string]bool, len(ids))
	for _, id := range ids {
		m[id] = true
	}
	t.blocked.Store(&m)
}

// Unblock ends a Block.
func (t *TCPTransport) Unblock() { t.blocked.Store(nil) }

func (t *TCPTransport) isBlocked(id string) bool {
	m := t.blocked.Load()
	return m != nil && (*m)[id]
}

type peerConn struct {
	id, addr string
	q        chan Message
}

// NewTCPTransport listens on listenAddr and connects lazily to every peer.
// peers maps node ID -> address and may include self (it is skipped).
func NewTCPTransport(self, listenAddr string, peers map[string]string) (*TCPTransport, error) {
	ln, err := net.Listen("tcp", listenAddr)
	if err != nil {
		return nil, err
	}
	t := &TCPTransport{
		self:    self,
		ln:      ln,
		recvC:   make(chan Message, recvQueueSize),
		peers:   make(map[string]*peerConn),
		closed:  make(chan struct{}),
		inbound: make(map[net.Conn]struct{}),
	}
	for id, addr := range peers {
		if id == self {
			continue
		}
		p := &peerConn{id: id, addr: addr, q: make(chan Message, peerQueueSize)}
		t.peers[id] = p
		t.wg.Add(1)
		go t.writeLoop(p)
	}
	t.wg.Add(1)
	go t.acceptLoop()
	return t, nil
}

// Addr is the address the transport is listening on.
func (t *TCPTransport) Addr() string { return t.ln.Addr().String() }

func (t *TCPTransport) Send(m Message) {
	p, ok := t.peers[m.To]
	if !ok || t.isBlocked(m.To) {
		return
	}
	select {
	case p.q <- m:
	default:
		t.Dropped.Add(1) // peer is too slow or down; Raft will re-send
	}
}

func (t *TCPTransport) Recv() <-chan Message { return t.recvC }

func (t *TCPTransport) Close() error {
	select {
	case <-t.closed:
		return nil
	default:
	}
	close(t.closed)
	err := t.ln.Close()
	t.mu.Lock()
	for c := range t.inbound {
		c.Close()
	}
	t.mu.Unlock()
	t.wg.Wait()
	return err
}

func (t *TCPTransport) isClosed() bool {
	select {
	case <-t.closed:
		return true
	default:
		return false
	}
}

func (t *TCPTransport) acceptLoop() {
	defer t.wg.Done()
	for {
		c, err := t.ln.Accept()
		if err != nil {
			if t.isClosed() {
				return
			}
			time.Sleep(10 * time.Millisecond)
			continue
		}
		if tc, ok := c.(*net.TCPConn); ok {
			tc.SetNoDelay(true) // heartbeats and small appends must not wait for Nagle
		}
		t.mu.Lock()
		t.inbound[c] = struct{}{}
		t.mu.Unlock()
		t.wg.Add(1)
		go t.readLoop(c)
	}
}

func (t *TCPTransport) readLoop(c net.Conn) {
	defer t.wg.Done()
	defer func() {
		c.Close()
		t.mu.Lock()
		delete(t.inbound, c)
		t.mu.Unlock()
	}()
	r := bufio.NewReaderSize(c, 1<<20)
	var hdr [4]byte
	var buf []byte
	for {
		if _, err := io.ReadFull(r, hdr[:]); err != nil {
			return
		}
		n := binary.BigEndian.Uint32(hdr[:])
		if n > maxFrameSize {
			log.Printf("raft transport: frame of %d bytes from %s, closing", n, c.RemoteAddr())
			return
		}
		if cap(buf) < int(n) {
			buf = make([]byte, n)
		}
		buf = buf[:n]
		if _, err := io.ReadFull(r, buf); err != nil {
			return
		}
		m, err := decodeMessage(buf)
		if err != nil {
			log.Printf("raft transport: bad message from %s: %v", c.RemoteAddr(), err)
			return
		}
		if t.isBlocked(m.From) {
			continue // partitioned: as if it never arrived
		}
		select {
		case t.recvC <- m: // blocks when the node is behind: natural back-pressure on this peer
		case <-t.closed:
			return
		}
	}
}

func (t *TCPTransport) writeLoop(p *peerConn) {
	defer t.wg.Done()
	var conn net.Conn
	var w *bufio.Writer
	var e encoder
	closeConn := func() {
		if conn != nil {
			conn.Close()
			conn, w = nil, nil
		}
	}
	defer closeConn()

	for {
		var m Message
		select {
		case m = <-p.q:
		case <-t.closed:
			return
		}
		if conn == nil {
			c, err := net.DialTimeout("tcp", p.addr, time.Second)
			if err != nil {
				// Peer is down. Drop this message (Raft will retry) and wait a bit
				// so a dead peer does not cost a dial per message.
				select {
				case <-time.After(dialRetryDelay):
				case <-t.closed:
					return
				}
				continue
			}
			if tc, ok := c.(*net.TCPConn); ok {
				tc.SetNoDelay(true)
			}
			conn, w = c, bufio.NewWriterSize(c, 1<<20)
		}
		// Write this message plus everything else already queued, then flush once.
		err := writeFrame(w, &e, m)
		for err == nil {
			select {
			case m = <-p.q:
				err = writeFrame(w, &e, m)
				continue
			default:
			}
			break
		}
		if err == nil {
			conn.SetWriteDeadline(time.Now().Add(2 * time.Second))
			err = w.Flush()
		}
		if err != nil {
			closeConn() // reconnect on the next message
		}
	}
}

func writeFrame(w *bufio.Writer, e *encoder, m Message) error {
	e.b = e.b[:0]
	encodeMessage(e, m)
	if len(e.b) > maxFrameSize {
		return errors.New("raft transport: message too large")
	}
	var hdr [4]byte
	binary.BigEndian.PutUint32(hdr[:], uint32(len(e.b)))
	if _, err := w.Write(hdr[:]); err != nil {
		return err
	}
	_, err := w.Write(e.b)
	return err
}
