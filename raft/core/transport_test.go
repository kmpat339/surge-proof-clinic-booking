package core

import (
	"reflect"
	"testing"
	"time"
)

func sampleMessage() Message {
	return Message{
		Type: MsgApp, From: "n1", To: "n2", Term: 7, LogTerm: 6, Index: 41, Commit: 40,
		Entries: []Entry{
			{Index: 42, Term: 7, Type: EntryNormal, Data: []byte("hold slot 10:30")},
			{Index: 43, Term: 7, Type: EntryNoop},
		},
		Reject: true, Hint: 12, HintTerm: 3, Ctx: 99,
	}
}

func TestMessageRoundTrip(t *testing.T) {
	var e encoder
	m := sampleMessage()
	encodeMessage(&e, m)
	got, err := decodeMessage(e.b)
	if err != nil {
		t.Fatal(err)
	}
	// A nil and an empty Data slice mean the same thing; normalize before comparing.
	for i := range got.Entries {
		if len(got.Entries[i].Data) == 0 {
			got.Entries[i].Data = nil
		}
	}
	if !reflect.DeepEqual(got, m) {
		t.Fatalf("round trip mismatch:\n got %+v\nwant %+v", got, m)
	}
}

func TestMessageDecodeTruncated(t *testing.T) {
	var e encoder
	encodeMessage(&e, sampleMessage())
	for cut := 0; cut < len(e.b); cut++ {
		if _, err := decodeMessage(e.b[:cut]); err == nil {
			t.Fatalf("decoding %d of %d bytes should fail", cut, len(e.b))
		}
	}
}

func TestTCPTransportDelivers(t *testing.T) {
	// Bind to free ports first so each side knows the other's address.
	a, err := NewTCPTransport("a", "127.0.0.1:0", nil)
	if err != nil {
		t.Fatal(err)
	}
	b, err := NewTCPTransport("b", "127.0.0.1:0", map[string]string{"a": a.Addr()})
	if err != nil {
		t.Fatal(err)
	}
	defer a.Close()
	defer b.Close()

	const n = 1000
	for i := 0; i < n; i++ {
		m := sampleMessage()
		m.From, m.To, m.Ctx = "b", "a", uint64(i)
		b.Send(m)
	}
	// One TCP connection per peer keeps messages in order.
	for i := 0; i < n; i++ {
		select {
		case m := <-a.Recv():
			if m.Ctx != uint64(i) {
				t.Fatalf("message %d arrived as #%d", m.Ctx, i)
			}
		case <-time.After(5 * time.Second):
			t.Fatalf("only %d of %d messages arrived", i, n)
		}
	}
}

func TestSimNetworkCutAndHeal(t *testing.T) {
	net := NewSimNetwork(1)
	a, b := net.Transport("a"), net.Transport("b")
	net.Isolate("a")
	a.Send(Message{Type: MsgHeartbeat, From: "a", To: "b"})
	select {
	case m := <-b.Recv():
		t.Fatalf("isolated node's message delivered: %v", m)
	case <-time.After(20 * time.Millisecond):
	}
	net.Heal()
	a.Send(Message{Type: MsgHeartbeat, From: "a", To: "b"})
	select {
	case <-b.Recv():
	case <-time.After(time.Second):
		t.Fatal("message not delivered after heal")
	}
}

// Block cuts Raft traffic both ways (experiment R3); Unblock restores it.
func TestTCPTransportBlock(t *testing.T) {
	a, err := NewTCPTransport("a", "127.0.0.1:0", nil)
	if err != nil {
		t.Fatal(err)
	}
	b, err := NewTCPTransport("b", "127.0.0.1:0", map[string]string{"a": a.Addr()})
	if err != nil {
		t.Fatal(err)
	}
	defer a.Close()
	defer b.Close()
	a.Block("b") // a refuses b's messages
	b.Send(Message{Type: MsgHeartbeat, From: "b", To: "a", Ctx: 1})
	select {
	case m := <-a.Recv():
		t.Fatalf("blocked message delivered: %v", m)
	case <-time.After(100 * time.Millisecond):
	}
	a.Unblock()
	b.Send(Message{Type: MsgHeartbeat, From: "b", To: "a", Ctx: 2})
	select {
	case m := <-a.Recv():
		if m.Ctx != 2 {
			t.Fatalf("got %v", m)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("message not delivered after Unblock")
	}
}

// Link faults: delay keeps order and adds latency; DropOut, DropIn and Loss=1
// lose messages; clearing the faults restores delivery.
func TestTCPTransportLinkFaults(t *testing.T) {
	a, err := NewTCPTransport("a", "127.0.0.1:0", nil)
	if err != nil {
		t.Fatal(err)
	}
	b, err := NewTCPTransport("b", "127.0.0.1:0", map[string]string{"a": a.Addr()})
	if err != nil {
		t.Fatal(err)
	}
	defer a.Close()
	defer b.Close()
	recv := func(want uint64, within time.Duration) time.Duration {
		t.Helper()
		start := time.Now()
		select {
		case m := <-a.Recv():
			if m.Ctx != want {
				t.Fatalf("got ctx %d, want %d", m.Ctx, want)
			}
			return time.Since(start)
		case <-time.After(within):
			t.Fatalf("message %d not delivered", want)
		}
		return 0
	}
	none := func() {
		t.Helper()
		select {
		case m := <-a.Recv():
			t.Fatalf("message delivered through a fault: %v", m)
		case <-time.After(100 * time.Millisecond):
		}
	}
	send := func(ctx uint64) { b.Send(Message{Type: MsgHeartbeat, From: "b", To: "a", Ctx: ctx}) }

	send(1)
	recv(1, 2*time.Second) // connection up

	b.SetLinkFaults(map[string]LinkFault{"a": {Delay: 150 * time.Millisecond, Jitter: 50 * time.Millisecond}})
	for i := uint64(2); i < 12; i++ {
		send(i)
	}
	if d := recv(2, 2*time.Second); d < 90*time.Millisecond {
		t.Fatalf("delayed message arrived after %v", d)
	}
	for i := uint64(3); i < 12; i++ {
		recv(i, time.Second) // in order despite jitter
	}

	b.SetLinkFaults(map[string]LinkFault{"a": {Loss: 1}})
	send(20)
	none()
	b.SetLinkFaults(map[string]LinkFault{"a": {DropOut: true}})
	send(21)
	none()
	b.SetLinkFaults(nil)
	a.SetLinkFaults(map[string]LinkFault{"b": {DropIn: true}})
	send(22)
	none()
	a.SetLinkFaults(nil)
	send(23)
	recv(23, 2*time.Second)
}
