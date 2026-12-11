package client

import (
	"context"
	"encoding/binary"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/kmpat339/surge-proof-clinic-booking/raft/internal/localcluster"
	"github.com/kmpat339/surge-proof-clinic-booking/raft/wire"
	"github.com/kmpat339/surge-proof-clinic-booking/src/slotstore"
)

func seedSlots(t *testing.T, c *Client, ids ...string) {
	t.Helper()
	req := wire.SeedRequest{}
	for _, id := range ids {
		req.Slots = append(req.Slots, wire.Slot{ClinicID: "c1", SlotID: id, Type: "covid"})
	}
	if err := c.Seed(context.Background(), req); err != nil {
		t.Fatal(err)
	}
}

// The hot operations go over the binary protocol, with the same answers,
// leader redirects and idempotent retries as over HTTP.
func TestBinaryProtocolEndToEnd(t *testing.T) {
	lc := localcluster.Start(t, localcluster.Options{})
	lc.Leader(3 * time.Second)
	// Followers first, so the first call is redirected to the leader.
	leader := lc.Leader(time.Second)
	var nodes []string
	for _, id := range lc.IDs {
		if id != leader {
			nodes = append(nodes, lc.Addr[id])
		}
	}
	nodes = append(nodes, lc.Addr[leader])
	c, err := New(Config{Nodes: nodes})
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	seedSlots(t, c, "a", "b")
	ctx := context.Background()
	h, err := c.Hold(ctx, "c1", "a", "alice", "k-alice")
	if err != nil {
		t.Fatal(err)
	}
	again, err := c.Hold(ctx, "c1", "a", "alice", "k-alice")
	if err != nil || again != h {
		t.Fatalf("retry got %+v %v, want the original %+v", again, err, h)
	}
	if _, err := c.Hold(ctx, "c1", "a", "bob", "k-bob"); !errors.Is(err, slotstore.ErrSlotTaken) {
		t.Fatalf("bob: %v", err)
	}
	if _, err := c.Hold(ctx, "c1", "zzz", "bob", "k-bob2"); !errors.Is(err, slotstore.ErrNotFound) {
		t.Fatalf("unknown slot: %v", err)
	}
	if err := c.Confirm(ctx, h); err != nil {
		t.Fatal(err)
	}
	if err := c.Release(ctx, h); !errors.Is(err, slotstore.ErrHoldExpired) {
		t.Fatalf("release after confirm: %v", err)
	}
	open, err := c.ListOpen(ctx, "c1", "covid")
	if err != nil || len(open) != 1 || open[0].SlotID != "b" {
		t.Fatalf("open = %+v, %v", open, err)
	}
	st := c.Stats()
	if st.BinAttempts == 0 {
		t.Fatalf("binary protocol never used: %+v", st)
	}
}

// A leader crash drops binary connections mid-request; the client retries
// with the same key on the new leader and gets one definite answer.
func TestBinaryProtocolSurvivesLeaderCrash(t *testing.T) {
	lc := localcluster.Start(t, localcluster.Options{})
	leader := lc.Leader(3 * time.Second)
	c, _ := New(Config{Nodes: lc.Addrs()})
	defer c.Close()
	seedSlots(t, c, "a", "b", "c")
	ctx := context.Background()
	if _, err := c.Hold(ctx, "c1", "a", "alice", "k1"); err != nil {
		t.Fatal(err)
	}
	lc.Kill(leader)
	h, err := c.Hold(ctx, "c1", "b", "bob", "k2")
	if err != nil {
		t.Fatalf("hold after leader crash: %v", err)
	}
	if err := c.Confirm(ctx, h); err != nil {
		t.Fatal(err)
	}
	lc.Restart(leader)
	if _, err := c.Hold(ctx, "c1", "c", "carol", "k3"); err != nil {
		t.Fatal(err)
	}
	if c.Stats().BinAttempts == 0 {
		t.Fatal("binary protocol never used")
	}
}

// ProtocolHTTP never touches the binary port.
func TestHTTPProtocolOption(t *testing.T) {
	lc := localcluster.Start(t, localcluster.Options{})
	lc.Leader(3 * time.Second)
	c, _ := New(Config{Nodes: lc.Addrs(), Protocol: ProtocolHTTP})
	seedSlots(t, c, "a")
	if _, err := c.Hold(context.Background(), "c1", "a", "alice", "k1"); err != nil {
		t.Fatal(err)
	}
	if c.Stats().BinAttempts != 0 {
		t.Fatal("binary protocol used although HTTP was asked for")
	}
}

// A server that receives a garbled frame answers bad_request or drops the
// connection; either way the client gets an error, not a hang.
func TestBinaryServerRejectsGarbage(t *testing.T) {
	lc := localcluster.Start(t, localcluster.Options{})
	lc.Leader(3 * time.Second)
	conn, err := net.Dial("tcp", lc.Bin["n1"])
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	conn.Write([]byte{0, 0, 0, 3, 9, 9, 9}) // wrong version, too short
	conn.SetReadDeadline(time.Now().Add(2 * time.Second))
	body, err := wire.ReadFrame(conn, nil)
	if err == nil {
		r, _ := wire.DecodeResponse(body, 0)
		if r.Code != wire.BinBadRequest {
			t.Fatalf("answer code %d", r.Code)
		}
	}
}

// The binary version of the lost-reply test: a proxy forwards a hold to the
// leader and cuts the connection the moment the answer comes back. The client
// retries with the same key and must get the same receipt.
func TestBinaryLostReplyGetsSameReceipt(t *testing.T) {
	var dropped atomic.Bool
	lc := localcluster.Start(t, localcluster.Options{WrapBin: func(id, addr string) string {
		return startDroppingProxy(t, addr, &dropped)
	}})
	lc.Leader(3 * time.Second)
	cl, _ := New(Config{Nodes: lc.Addrs(), AttemptTimeout: 500 * time.Millisecond})
	defer cl.Close()
	seedSlots(t, cl, "s")
	h, err := cl.Hold(context.Background(), "c1", "s", "alice", "k")
	if err != nil {
		t.Fatalf("hold after lost reply: %v", err)
	}
	if !dropped.Load() {
		t.Fatal("proxy never dropped a reply")
	}
	d := lc.Converge(3 * time.Second)
	if d.Slots[0].Status != "held" || !d.Slots[0].HoldUntil.Equal(h.ExpiresAt) {
		t.Fatalf("receipt %v does not match stored hold %+v", h.ExpiresAt, d.Slots[0])
	}
}

// startDroppingProxy forwards TCP to addr; the first time a reply carrying a
// hold receipt (code OK) passes through, it closes the connection instead of
// delivering it.
func startDroppingProxy(t *testing.T, addr string, dropped *atomic.Bool) string {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { ln.Close() })
	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			s, err := net.Dial("tcp", addr)
			if err != nil {
				c.Close()
				continue
			}
			go func() { io.Copy(s, c); s.Close() }()
			go func() {
				defer c.Close()
				defer s.Close()
				for {
					body, err := wire.ReadFrame(s, nil)
					if err != nil {
						return
					}
					if len(body) > 8 && body[8] == wire.BinOK && len(body) > 9 && dropped.CompareAndSwap(false, true) {
						return // the hold committed; the reply is lost
					}
					c.Write(append(binary.BigEndian.AppendUint32(nil, uint32(len(body))), body...))
				}
			}()
		}
	}()
	return ln.Addr().String()
}

// A shed request (429 busy) is either retried after a backoff or, with
// NoRetryBusy, reported at once as ErrBusy, never as an unknown outcome.
func TestBusyAnswers(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == wire.PathStatus {
			w.Write([]byte(`{"id":"n1"}`)) // no bin_addr: HTTP only
			return
		}
		w.WriteHeader(http.StatusTooManyRequests)
		w.Write([]byte(`{"error":"busy"}`))
	}))
	defer srv.Close()
	ctx := context.Background()
	c, _ := New(Config{Nodes: []string{srv.URL}, NoRetryBusy: true})
	if _, err := c.Hold(ctx, "c1", "a", "p", "k"); !errors.Is(err, ErrBusy) {
		t.Fatalf("NoRetryBusy: got %v", err)
	}
	c, _ = New(Config{Nodes: []string{srv.URL}, MaxRetryTime: 200 * time.Millisecond, BackoffBase: 5 * time.Millisecond})
	_, err := c.Hold(ctx, "c1", "a", "p", "k")
	if !errors.Is(err, ErrUnavailable) || c.Stats().Retries == 0 {
		t.Fatalf("retrying client: %v, %+v", err, c.Stats())
	}
}
