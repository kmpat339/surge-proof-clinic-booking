package client

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"net"
	"sync"
	"sync/atomic"
	"time"

	"github.com/kmpat339/surge-proof-clinic-booking/raft/wire"
)

// Binary protocol (wire/binary.go): a few persistent TCP connections per node,
// each carrying many requests at once. Answers come back by request ID.

// binConnsPerNode spreads requests over a few connections, so one slow
// reader or writer does not serialize everything.
const binConnsPerNode = 4

var errBinClosed = errors.New("raft client: binary connection closed")

type binResult struct {
	body []byte
	err  error
}

// binConn is one multiplexed connection.
type binConn struct {
	addr    string
	conn    net.Conn
	out     chan []byte
	done    chan struct{} // closed when the connection fails
	mu      sync.Mutex
	pending map[uint64]chan binResult
	closed  bool
	err     error
}

func dialBin(ctx context.Context, addr string) (*binConn, error) {
	var d net.Dialer
	c, err := d.DialContext(ctx, "tcp", addr)
	if err != nil {
		return nil, err
	}
	if tc, ok := c.(*net.TCPConn); ok {
		tc.SetNoDelay(true)
	}
	bc := &binConn{addr: addr, conn: c, out: make(chan []byte, 1024),
		done: make(chan struct{}), pending: map[uint64]chan binResult{}}
	go bc.writeLoop()
	go bc.readLoop()
	return bc, nil
}

// writeLoop writes queued requests and flushes when the queue is empty, so a
// burst of requests goes out in one system call.
func (bc *binConn) writeLoop() {
	w := bufio.NewWriterSize(bc.conn, 64<<10)
	for {
		var frame []byte
		select {
		case frame = <-bc.out:
		case <-bc.done:
			return
		}
		if _, err := w.Write(frame); err != nil {
			bc.fail(err)
			return
		}
		if len(bc.out) == 0 {
			if err := w.Flush(); err != nil {
				bc.fail(err)
				return
			}
		}
	}
}

func (bc *binConn) readLoop() {
	r := bufio.NewReaderSize(bc.conn, 64<<10)
	for {
		body, err := wire.ReadFrame(r, nil)
		if err != nil {
			bc.fail(err)
			return
		}
		id, ok := wire.PeekResponseID(body)
		if !ok {
			bc.fail(wire.ErrBinFrame)
			return
		}
		bc.mu.Lock()
		ch := bc.pending[id]
		delete(bc.pending, id)
		bc.mu.Unlock()
		if ch != nil {
			ch <- binResult{body: body}
		}
	}
}

// fail closes the connection and fails every request waiting on it. Their
// outcome is unknown (they may have been applied), so callers retry.
func (bc *binConn) fail(err error) {
	bc.mu.Lock()
	if bc.closed {
		bc.mu.Unlock()
		return
	}
	bc.closed, bc.err = true, err
	pending := bc.pending
	bc.pending = nil
	close(bc.done)
	bc.mu.Unlock()
	bc.conn.Close()
	for _, ch := range pending {
		ch <- binResult{err: fmt.Errorf("%w: %v", errBinClosed, err)}
	}
}

func (bc *binConn) isClosed() bool {
	bc.mu.Lock()
	defer bc.mu.Unlock()
	return bc.closed
}

// call sends one request and waits for its answer (or ctx).
func (bc *binConn) call(ctx context.Context, id uint64, frame []byte) ([]byte, error) {
	ch := make(chan binResult, 1)
	bc.mu.Lock()
	if bc.closed {
		bc.mu.Unlock()
		return nil, errBinClosed
	}
	bc.pending[id] = ch
	bc.mu.Unlock()
	select {
	case bc.out <- frame:
	case <-bc.done:
		// fail() already answered (or will answer) ch; take that answer.
	case <-ctx.Done():
		bc.forget(id)
		return nil, ctx.Err()
	}
	select {
	case res := <-ch:
		return res.body, res.err
	case <-ctx.Done():
		bc.forget(id)
		return nil, ctx.Err()
	}
}

func (bc *binConn) forget(id uint64) {
	bc.mu.Lock()
	if bc.pending != nil {
		delete(bc.pending, id)
	}
	bc.mu.Unlock()
}

func (bc *binConn) close() { bc.fail(errBinClosed) }

// binPool holds the connections to one node.
type binPool struct {
	addr  string
	mu    sync.Mutex
	conns [binConnsPerNode]*binConn
	next  atomic.Uint64
}

func (p *binPool) get(ctx context.Context) (*binConn, error) {
	i := p.next.Add(1) % binConnsPerNode
	p.mu.Lock()
	defer p.mu.Unlock()
	if c := p.conns[i]; c != nil && !c.isClosed() {
		return c, nil
	}
	dctx, cancel := context.WithTimeout(ctx, time.Second)
	defer cancel()
	c, err := dialBin(dctx, p.addr)
	if err != nil {
		return nil, err
	}
	p.conns[i] = c
	return c, nil
}

func (p *binPool) close() {
	p.mu.Lock()
	defer p.mu.Unlock()
	for i, c := range p.conns {
		if c != nil {
			c.close()
			p.conns[i] = nil
		}
	}
}

// ---------------------------------------------------------------- discovery

// binAddrFor returns the binary address of the node whose API is at target
// ("" = use HTTP). Nodes advertise it in /status; the answer is cached, and
// a node that cannot be reached right now is asked again next time.
func (c *Client) binAddrFor(ctx context.Context, target string) string {
	if c.cfg.Protocol == ProtocolHTTP {
		return ""
	}
	c.binMu.Lock()
	addr, ok := c.binAddrs[target]
	c.binMu.Unlock()
	if ok {
		return addr
	}
	sctx, cancel := context.WithTimeout(ctx, 500*time.Millisecond)
	defer cancel()
	st, err := c.NodeStatus(sctx, target)
	if err != nil {
		return "" // unreachable: let the HTTP attempt fail and retry as usual
	}
	c.binMu.Lock()
	c.binAddrs[target] = st.BinAddr
	c.binMu.Unlock()
	return st.BinAddr
}

// forgetBinAddr drops a cached binary address that could not be dialed (the
// node may have restarted on another port).
func (c *Client) forgetBinAddr(target string) {
	c.binMu.Lock()
	delete(c.binAddrs, target)
	if p := c.binPools[target]; p != nil {
		p.close()
		delete(c.binPools, target)
	}
	c.binMu.Unlock()
}

func (c *Client) pool(target, addr string) *binPool {
	c.binMu.Lock()
	defer c.binMu.Unlock()
	p := c.binPools[target]
	if p == nil || p.addr != addr {
		if p != nil {
			p.close()
		}
		p = &binPool{addr: addr}
		c.binPools[target] = p
	}
	return p
}

// attemptBin performs one binary exchange with the node whose API is at
// target. Like attempt, aerr is set only when no answer was received.
func (c *Client) attemptBin(ctx context.Context, target, addr string, req *wire.BinRequest, onOK func(*wire.BinResponse)) (int, wire.ErrorBody, error) {
	c.attempts.Add(1)
	c.binAttempts.Add(1)
	actx, cancel := context.WithTimeout(ctx, c.cfg.AttemptTimeout)
	defer cancel()
	conn, err := c.pool(target, addr).get(actx)
	if err != nil {
		c.forgetBinAddr(target)
		return 0, wire.ErrorBody{}, err
	}
	req.ID = c.binID.Add(1)
	body, err := conn.call(actx, req.ID, wire.AppendRequest(nil, req))
	if err != nil {
		return 0, wire.ErrorBody{}, err
	}
	resp, err := wire.DecodeResponse(body, req.Op)
	if err != nil {
		return 0, wire.ErrorBody{}, fmt.Errorf("decode reply: %w", err)
	}
	if resp.Code == wire.BinOK {
		if onOK != nil {
			onOK(&resp)
		}
		return 200, wire.ErrorBody{}, nil
	}
	eb := wire.ErrorBody{Error: wire.BinCodeName(resp.Code), Message: resp.Message, Leader: resp.Leader, LeaderAddr: resp.LeaderAddr}
	return wire.HTTPStatus(eb.Error), eb, nil
}

// Close closes the client's binary connections.
func (c *Client) Close() {
	c.binMu.Lock()
	defer c.binMu.Unlock()
	for t, p := range c.binPools {
		p.close()
		delete(c.binPools, t)
	}
}
