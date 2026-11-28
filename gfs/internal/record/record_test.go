package record

import (
	"bytes"
	"errors"
	"testing"
)

func TestRoundTrip(t *testing.T) {
	var c ClientID
	copy(c[:], "0123456789abcdef")
	payload := []byte("hello, record append")
	b := EncodeData(c, 42, 3, payload)
	h, p, err := Decode(b)
	if err != nil {
		t.Fatal(err)
	}
	if h.Kind != KindData || h.Seq != 42 || h.Attempt != 3 || h.Client != c || int(h.Length) != len(b) {
		t.Fatalf("bad header %+v", h)
	}
	if !bytes.Equal(p, payload) {
		t.Fatalf("payload mismatch")
	}
	id := h.ReqID()
	cl, seq, err := SplitReqID(id)
	if err != nil || cl != c.String() || seq != 42 {
		t.Fatalf("req id %q -> %q %d %v", id, cl, seq, err)
	}
}

func TestCorruptionDetected(t *testing.T) {
	var c ClientID
	b := EncodeData(c, 1, 1, []byte("payload"))
	b[HeaderSize+2] ^= 0xff
	if _, _, err := Decode(b); !errors.Is(err, ErrCRC) {
		t.Fatalf("want ErrCRC, got %v", err)
	}
	b = EncodeData(c, 1, 1, []byte("payload"))
	b[9] ^= 0x01
	if _, _, err := Decode(b); !errors.Is(err, ErrHeaderCRC) {
		t.Fatalf("want ErrHeaderCRC, got %v", err)
	}
}

func TestParseAllWithPadding(t *testing.T) {
	var c ClientID
	r1 := EncodeData(c, 1, 1, []byte("one"))
	pad := EncodePad(100, c, 2, 1)
	r3 := EncodeData(c, 3, 1, []byte("three"))
	buf := append(append(append([]byte{}, r1...), pad...), r3...)
	recs, err := ParseAll(buf, 1000)
	if err != nil {
		t.Fatal(err)
	}
	if len(recs) != 3 || recs[1].Kind != KindPad || recs[2].Offset != 1000+uint64(len(r1))+100 {
		t.Fatalf("unexpected parse %+v", recs)
	}
	// A torn record (half written) must not parse.
	torn := append(append([]byte{}, r1...), r3[:len(r3)/2]...)
	if _, err := ParseAll(torn, 0); err == nil {
		t.Fatal("torn record parsed")
	}
}
