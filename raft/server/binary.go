package server

import (
	"bufio"
	"context"
	"errors"
	"net"
	"sync"
	"time"

	"github.com/kmpat339/surge-proof-clinic-booking/raft/wire"
	"github.com/kmpat339/surge-proof-clinic-booking/src/slotstore"
)

var binOpNames = map[uint8]string{wire.BinHold: "BIN hold", wire.BinConfirm: "BIN confirm",
	wire.BinRelease: "BIN release", wire.BinList: "BIN list"}

// ServeBinary serves the binary protocol (wire/binary.go) on ln until ln is
// closed. Each connection carries many requests at once: every request runs
// on its own goroutine, and answers go back in whatever order they finish.
func (s *Server) ServeBinary(ln net.Listener) error {
	s.binMu.Lock()
	s.binLn = ln
	if s.binConns == nil {
		s.binConns = map[net.Conn]struct{}{}
	}
	s.binMu.Unlock()
	var wg sync.WaitGroup
	defer wg.Wait()
	for {
		c, err := ln.Accept()
		if err != nil {
			if errors.Is(err, net.ErrClosed) {
				return nil
			}
			return err
		}
		s.binMu.Lock()
		s.binConns[c] = struct{}{}
		s.binMu.Unlock()
		wg.Add(1)
		go func() {
			defer wg.Done()
			s.serveBinConn(c)
			s.binMu.Lock()
			delete(s.binConns, c)
			s.binMu.Unlock()
		}()
	}
}

// CloseBinary stops the binary listener and drops every binary connection
// (what a crash does to them).
func (s *Server) CloseBinary() {
	s.binMu.Lock()
	defer s.binMu.Unlock()
	if s.binLn != nil {
		s.binLn.Close()
	}
	for c := range s.binConns {
		c.Close()
	}
}

func (s *Server) serveBinConn(c net.Conn) {
	defer c.Close()
	if tc, ok := c.(*net.TCPConn); ok {
		tc.SetNoDelay(true)
	}
	out := make(chan []byte, 1024)
	done := make(chan struct{})
	var inflight sync.WaitGroup

	// Writer: write every answer that is ready, flush once the queue is empty,
	// so many answers share one system call under load.
	go func() {
		defer close(done)
		w := bufio.NewWriterSize(c, 64<<10)
		for frame := range out {
			if _, err := w.Write(frame); err != nil {
				for range out { // drain so handlers never block
				}
				return
			}
			if len(out) == 0 {
				if err := w.Flush(); err != nil {
					for range out {
					}
					return
				}
			}
		}
		w.Flush()
	}()

	r := bufio.NewReaderSize(c, 64<<10)
	for {
		body, err := wire.ReadFrame(r, nil)
		if err != nil {
			break // connection closed or a bad frame: drop the connection
		}
		req, err := wire.DecodeRequest(body)
		if err != nil {
			resp := wire.BinResponse{ID: req.ID, Code: wire.BinBadRequest, Message: err.Error()}
			out <- wire.AppendResponse(nil, 0, &resp)
			continue
		}
		inflight.Add(1)
		go func() {
			defer inflight.Done()
			out <- s.binHandle(&req)
		}()
	}
	inflight.Wait()
	close(out)
	<-done
}

func (s *Server) binHandle(req *wire.BinRequest) []byte {
	start := time.Now()
	ctx, cancel := context.WithTimeout(context.Background(), s.Timeout)
	defer cancel()
	resp := wire.BinResponse{ID: req.ID}
	var err error
	switch req.Op {
	case wire.BinHold:
		if req.ClinicID == "" || req.SlotID == "" || req.PatientID == "" || req.IdempotencyKey == "" {
			err = errBad("clinic_id, slot_id, patient_id and idempotency_key are required")
			break
		}
		var h slotstore.Hold
		h, err = s.repForHold(req.ClinicID, req.SlotID, req.PatientID).Hold(ctx, req.ClinicID, req.SlotID, req.PatientID, req.IdempotencyKey)
		resp.Receipt = wire.Receipt{ClinicID: h.ClinicID, SlotID: h.SlotID, PatientID: h.PatientID, ExpiresAt: h.ExpiresAt, Replayed: h.Replayed}
	case wire.BinConfirm, wire.BinRelease:
		if req.ClinicID == "" || req.SlotID == "" || req.PatientID == "" {
			err = errBad("clinic_id, slot_id and patient_id are required")
			break
		}
		h := slotstore.Hold{ClinicID: req.ClinicID, SlotID: req.SlotID, PatientID: req.PatientID, ExpiresAt: req.ExpiresAt}
		if req.Op == wire.BinConfirm {
			err = s.repForHold(req.ClinicID, req.SlotID, req.PatientID).Confirm(ctx, h)
		} else {
			err = s.repForHold(req.ClinicID, req.SlotID, req.PatientID).Release(ctx, h)
		}
	case wire.BinList:
		if req.ClinicID == "" || req.Type == "" {
			err = errBad("clinic and type are required")
			break
		}
		var open []slotstore.Slot
		open, err = s.repFor(req.ClinicID).ListOpenView(ctx, req.ClinicID, req.Type)
		resp.Slots = make([]wire.Slot, len(open))
		for i, sl := range open {
			resp.Slots[i] = wire.Slot{ClinicID: sl.ClinicID, SlotID: sl.SlotID, Type: sl.Type, Start: sl.Start}
		}
	}
	code := "ok"
	if err != nil {
		eb := s.errorBody(err)
		resp = wire.BinResponse{ID: req.ID, Code: wire.BinCodeOf(eb.Error), Leader: eb.Leader,
			LeaderAddr: eb.LeaderAddr, Message: eb.Message}
		code = eb.Error
	}
	name := binOpNames[req.Op]
	s.httpReqs.With("BIN", name, code).Inc()
	s.httpLat.With("BIN", name).ObserveDuration(time.Since(start))
	return wire.AppendResponse(nil, req.Op, &resp)
}
