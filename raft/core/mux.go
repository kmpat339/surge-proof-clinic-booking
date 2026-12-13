package core

import (
	"sync"
	"sync/atomic"
)

// Mux splits one transport into n, one per Raft group (Multi-Raft). Every
// group's node sends and receives through its own Transport; all of them
// share the underlying connections, so n groups cost one TCP connection per
// pair of machines, not n. Messages carry their group number (Message.Group).
//
// A message for a group that does not exist is dropped. Closing any of the
// returned transports closes the shared one (and so all of them).
func Mux(t Transport, n int) []Transport {
	m := &mux{t: t, out: make([]chan Message, n), done: make(chan struct{})}
	ts := make([]Transport, n)
	for g := range ts {
		m.out[g] = make(chan Message, recvQueueSize)
		ts[g] = &groupTransport{m: m, g: uint32(g)}
	}
	go m.run()
	return ts
}

type mux struct {
	t       Transport
	out     []chan Message
	once    sync.Once
	done    chan struct{}
	dropped atomic.Uint64
}

func (m *mux) run() {
	for {
		var msg Message
		select {
		case msg = <-m.t.Recv():
		case <-m.done:
			return
		}
		if int(msg.Group) >= len(m.out) {
			m.dropped.Add(1)
			continue
		}
		// Block while that group's node is behind: the same back-pressure a
		// single node puts on its peers.
		select {
		case m.out[msg.Group] <- msg:
		case <-m.done:
			return
		}
	}
}

type groupTransport struct {
	m *mux
	g uint32
}

func (t *groupTransport) Send(msg Message) {
	msg.Group = t.g
	t.m.t.Send(msg)
}

func (t *groupTransport) Recv() <-chan Message { return t.m.out[t.g] }

func (t *groupTransport) Close() error {
	var err error
	t.m.once.Do(func() {
		close(t.m.done)
		err = t.m.t.Close()
	})
	return err
}
