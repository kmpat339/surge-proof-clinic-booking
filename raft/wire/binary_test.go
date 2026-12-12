package wire

import (
	"bytes"
	"reflect"
	"testing"
	"time"
)

func TestBinaryRequestRoundTrip(t *testing.T) {
	exp := time.Date(2026, 12, 14, 9, 5, 0, 123, time.UTC)
	for _, r := range []BinRequest{
		{ID: 1, Op: BinHold, ClinicID: "c1", SlotID: "s1", PatientID: "p1", IdempotencyKey: "k1"},
		{ID: 2, Op: BinConfirm, ClinicID: "c1", SlotID: "s1", PatientID: "p1", ExpiresAt: exp},
		{ID: 3, Op: BinRelease, ClinicID: "c1", SlotID: "s1", PatientID: "p1"},
		{ID: 4, Op: BinList, ClinicID: "c1", Type: "covid"},
	} {
		frame := AppendRequest(nil, &r)
		body, err := ReadFrame(bytes.NewReader(frame), nil)
		if err != nil {
			t.Fatal(err)
		}
		got, err := DecodeRequest(body)
		if err != nil || !reflect.DeepEqual(got, r) {
			t.Fatalf("got %+v (%v), want %+v", got, err, r)
		}
	}
}

func TestBinaryResponseRoundTrip(t *testing.T) {
	exp := time.Date(2026, 12, 14, 9, 5, 0, 0, time.UTC)
	cases := []struct {
		op uint8
		r  BinResponse
	}{
		{BinHold, BinResponse{ID: 7, Receipt: Receipt{ClinicID: "c", SlotID: "s", PatientID: "p", ExpiresAt: exp}}},
		{BinList, BinResponse{ID: 8, Slots: []Slot{{ClinicID: "c", SlotID: "a", Type: "t", Start: exp}, {ClinicID: "c", SlotID: "b", Type: "t"}}}},
		{BinList, BinResponse{ID: 9, Slots: []Slot{}}},
		{BinConfirm, BinResponse{ID: 10}},
		{BinHold, BinResponse{ID: 11, Code: BinNotLeader, Leader: "n2", LeaderAddr: "10.0.0.2:7000"}},
		{BinHold, BinResponse{ID: 12, Code: BinInternal, Message: "boom"}},
		{BinRelease, BinResponse{ID: 13, Code: BinHoldExpired}},
	}
	for _, c := range cases {
		frame := AppendResponse(nil, c.op, &c.r)
		body, err := ReadFrame(bytes.NewReader(frame), nil)
		if err != nil {
			t.Fatal(err)
		}
		if id, _ := PeekResponseID(body); id != c.r.ID {
			t.Fatalf("peeked id %d", id)
		}
		got, err := DecodeResponse(body, c.op)
		if err != nil || !reflect.DeepEqual(got, c.r) {
			t.Fatalf("got %+v (%v), want %+v", got, err, c.r)
		}
	}
}

func TestBinaryCodesMatchHTTPCodes(t *testing.T) {
	for _, code := range []string{CodeSlotTaken, CodePatientHasHold, CodeNotFound, CodeHoldExpired, CodeNotLeader, CodeRetry, CodeBadRequest, CodeInternal} {
		if BinCodeName(BinCodeOf(code)) != code {
			t.Fatalf("code %q does not round-trip", code)
		}
	}
}

func TestBinaryRejectsGarbage(t *testing.T) {
	if _, err := DecodeRequest([]byte{9, 0, 0}); err == nil {
		t.Fatal("bad version accepted")
	}
	r := BinRequest{ID: 1, Op: BinHold, ClinicID: "c1", SlotID: "s1", PatientID: "p1", IdempotencyKey: "k"}
	frame := AppendRequest(nil, &r)
	if _, err := DecodeRequest(frame[4 : len(frame)-2]); err == nil {
		t.Fatal("truncated request accepted")
	}
}
