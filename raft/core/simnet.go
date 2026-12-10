package core

import (
	"math/rand"
	"sync"
	"time"
)

// SimNetwork is an in-memory network for tests. It can drop, delay (and so
// reorder) messages, cut links between nodes, and isolate a node completely.
// Chaos tests use it to create the failures that are rare on a real network
// but are exactly where consensus bugs hide.
type SimNetwork struct {
	mu        sync.Mutex
	rng       *rand.Rand
	endpoints map[string]*simEndpoint
	cut       map[[2]string]bool // directed links that drop everything
	dropRate  float64
	delayMin  time.Duration
	delayMax  time.Duration
}

// NewSimNetwork creates an empty network. The seed makes drop/delay choices
// repeatable so a failing chaos test can be rerun.
func NewSimNetwork(seed int64) *SimNetwork {
	return &SimNetwork{
		rng:       rand.New(rand.NewSource(seed)),
		endpoints: make(map[string]*simEndpoint),
		cut:       make(map[[2]string]bool),
	}
}

// Transport returns a fresh endpoint for node id, replacing any old one
// (a restarted node gets a new endpoint; messages to the old one are lost).
func (n *SimNetwork) Transport(id string) Transport {
	n.mu.Lock()
	defer n.mu.Unlock()
	if old, ok := n.endpoints[id]; ok {
		old.closed = true
	}
	ep := &simEndpoint{net: n, id: id, recvC: make(chan Message, recvQueueSize)}
	n.endpoints[id] = ep
	return ep
}

// SetDropRate makes every message independently lost with probability p.
func (n *SimNetwork) SetDropRate(p float64) {
	n.mu.Lock()
	n.dropRate = p
	n.mu.Unlock()
}

// SetDelay delays each message by a random time in [min, max]; different
// delays reorder messages.
func (n *SimNetwork) SetDelay(min, max time.Duration) {
	n.mu.Lock()
	n.delayMin, n.delayMax = min, max
	n.mu.Unlock()
}

// Isolate cuts every link to and from id (the node keeps running).
func (n *SimNetwork) Isolate(id string) {
	n.mu.Lock()
	defer n.mu.Unlock()
	for other := range n.endpoints {
		if other != id {
			n.cut[[2]string{id, other}] = true
			n.cut[[2]string{other, id}] = true
		}
	}
}

// CutLink drops messages from a to b only (one direction).
func (n *SimNetwork) CutLink(a, b string) {
	n.mu.Lock()
	n.cut[[2]string{a, b}] = true
	n.mu.Unlock()
}

// Heal restores every link (drop rate and delay are unchanged).
func (n *SimNetwork) Heal() {
	n.mu.Lock()
	n.cut = make(map[[2]string]bool)
	n.mu.Unlock()
}

func (n *SimNetwork) send(m Message) {
	n.mu.Lock()
	dst, ok := n.endpoints[m.To]
	src := n.endpoints[m.From]
	if !ok || dst.closed || (src != nil && src.closed) || n.cut[[2]string{m.From, m.To}] ||
		(n.dropRate > 0 && n.rng.Float64() < n.dropRate) {
		n.mu.Unlock()
		return
	}
	var delay time.Duration
	if n.delayMax > 0 {
		delay = n.delayMin + time.Duration(n.rng.Int63n(int64(n.delayMax-n.delayMin)+1))
	}
	n.mu.Unlock()

	m = cloneMessage(m) // the receiver must never share slices with the sender
	if delay == 0 {
		dst.deliver(m)
		return
	}
	time.AfterFunc(delay, func() { dst.deliver(m) })
}

type simEndpoint struct {
	net    *SimNetwork
	id     string
	recvC  chan Message
	closed bool // guarded by net.mu
}

func (e *simEndpoint) Send(m Message)        { e.net.send(m) }
func (e *simEndpoint) Recv() <-chan Message { return e.recvC }

func (e *simEndpoint) Close() error {
	e.net.mu.Lock()
	e.closed = true
	e.net.mu.Unlock()
	return nil
}

func (e *simEndpoint) deliver(m Message) {
	e.net.mu.Lock()
	closed := e.closed
	e.net.mu.Unlock()
	if closed {
		return
	}
	select {
	case e.recvC <- m:
	default: // receiver overloaded: drop, as a real kernel buffer would
	}
}

func cloneMessage(m Message) Message {
	if len(m.Entries) > 0 {
		es := make([]Entry, len(m.Entries))
		for i, en := range m.Entries {
			en.Data = append([]byte(nil), en.Data...)
			es[i] = en
		}
		m.Entries = es
	}
	return m
}
