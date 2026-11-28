// Package record defines the self-describing on-disk record format.
//
// Every reserved range in a chunk holds exactly one framed record: either a
// data record written by a client append, or a padding record written by
// recovery over an aborted range. The header carries the request ID and
// checksums, so chunk contents can be parsed and validated without metadata.
//
// Header layout (little endian, 48 bytes):
//
//	0  magic      u32  "GFSR"
//	4  kind       u8   1 = data, 2 = padding
//	5  reserved   [3]
//	8  length     u32  header + payload
//	12 attempt    u32
//	16 crc        u32  CRC-32C of the payload
//	20 client id  [16]
//	36 seq        u64
//	44 header crc u32  CRC-32C of bytes [0, 44)
package record

import (
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"hash/crc32"
	"strconv"
	"strings"
)

const (
	HeaderSize = 48
	Magic      = 0x52534647 // "GFSR" read as little endian

	KindData uint8 = 1
	KindPad  uint8 = 2
)

var castagnoli = crc32.MakeTable(crc32.Castagnoli)

// Checksum is the payload checksum used everywhere in the system.
func Checksum(p []byte) uint32 { return crc32.Checksum(p, castagnoli) }

// ClientID is a 16-byte random identifier, printed as 32 hex characters.
type ClientID [16]byte

func (c ClientID) String() string { return hex.EncodeToString(c[:]) }

// ParseClientID parses the 32-hex-character form.
func ParseClientID(s string) (ClientID, error) {
	var c ClientID
	b, err := hex.DecodeString(s)
	if err != nil || len(b) != len(c) {
		return c, fmt.Errorf("bad client id %q", s)
	}
	copy(c[:], b)
	return c, nil
}

// ReqID formats a request ID as "<client hex>-<seq>".
func ReqID(client string, seq uint64) string { return client + "-" + strconv.FormatUint(seq, 10) }

// SplitReqID is the inverse of ReqID.
func SplitReqID(id string) (string, uint64, error) {
	i := strings.LastIndexByte(id, '-')
	if i < 0 {
		return "", 0, fmt.Errorf("bad request id %q", id)
	}
	seq, err := strconv.ParseUint(id[i+1:], 10, 64)
	if err != nil {
		return "", 0, fmt.Errorf("bad request id %q", id)
	}
	return id[:i], seq, nil
}

// Header is the decoded record header.
type Header struct {
	Kind    uint8
	Length  uint32
	Attempt uint32
	CRC     uint32
	Client  ClientID
	Seq     uint64
}

// ReqID returns the request ID carried by the header.
func (h Header) ReqID() string { return ReqID(h.Client.String(), h.Seq) }

var (
	ErrShort     = errors.New("record: short buffer")
	ErrMagic     = errors.New("record: bad magic")
	ErrHeaderCRC = errors.New("record: header checksum mismatch")
	ErrLength    = errors.New("record: bad length")
	ErrCRC       = errors.New("record: payload checksum mismatch")
)

func putHeader(b []byte, h Header) {
	binary.LittleEndian.PutUint32(b[0:], Magic)
	b[4] = h.Kind
	b[5], b[6], b[7] = 0, 0, 0
	binary.LittleEndian.PutUint32(b[8:], h.Length)
	binary.LittleEndian.PutUint32(b[12:], h.Attempt)
	binary.LittleEndian.PutUint32(b[16:], h.CRC)
	copy(b[20:36], h.Client[:])
	binary.LittleEndian.PutUint64(b[36:], h.Seq)
	binary.LittleEndian.PutUint32(b[44:], crc32.Checksum(b[:44], castagnoli))
}

// EncodeData frames a payload as a data record.
func EncodeData(client ClientID, seq uint64, attempt uint32, payload []byte) []byte {
	b := make([]byte, HeaderSize+len(payload))
	putHeader(b, Header{
		Kind:    KindData,
		Length:  uint32(len(b)),
		Attempt: attempt,
		CRC:     Checksum(payload),
		Client:  client,
		Seq:     seq,
	})
	copy(b[HeaderSize:], payload)
	return b
}

// EncodePad builds a padding record that fills length bytes. It records which
// request attempt it replaced, for debugging.
func EncodePad(length uint32, client ClientID, seq uint64, attempt uint32) []byte {
	if length < HeaderSize {
		length = HeaderSize
	}
	b := make([]byte, length)
	putHeader(b, Header{
		Kind:    KindPad,
		Length:  length,
		Attempt: attempt,
		CRC:     Checksum(b[HeaderSize:]),
		Client:  client,
		Seq:     seq,
	})
	return b
}

// DecodeHeader validates and decodes the header at the start of b.
func DecodeHeader(b []byte) (Header, error) {
	var h Header
	if len(b) < HeaderSize {
		return h, ErrShort
	}
	if binary.LittleEndian.Uint32(b[0:]) != Magic {
		return h, ErrMagic
	}
	if binary.LittleEndian.Uint32(b[44:]) != crc32.Checksum(b[:44], castagnoli) {
		return h, ErrHeaderCRC
	}
	h.Kind = b[4]
	h.Length = binary.LittleEndian.Uint32(b[8:])
	h.Attempt = binary.LittleEndian.Uint32(b[12:])
	h.CRC = binary.LittleEndian.Uint32(b[16:])
	copy(h.Client[:], b[20:36])
	h.Seq = binary.LittleEndian.Uint64(b[36:])
	if h.Length < HeaderSize || (h.Kind != KindData && h.Kind != KindPad) {
		return h, ErrLength
	}
	return h, nil
}

// Decode validates a complete framed record (header and payload checksum).
func Decode(b []byte) (Header, []byte, error) {
	h, err := DecodeHeader(b)
	if err != nil {
		return h, nil, err
	}
	if int(h.Length) > len(b) {
		return h, nil, ErrShort
	}
	payload := b[HeaderSize:h.Length]
	if Checksum(payload) != h.CRC {
		return h, nil, ErrCRC
	}
	return h, payload, nil
}

// Record is one parsed record from a chunk.
type Record struct {
	Header
	Offset  uint64
	Payload []byte
}

// ParseAll parses back-to-back records covering all of b. data starts at
// chunk offset base. Padding records are returned too (Kind == KindPad).
func ParseAll(b []byte, base uint64) ([]Record, error) {
	var out []Record
	for p := 0; p < len(b); {
		h, payload, err := Decode(b[p:])
		if err != nil {
			return out, fmt.Errorf("offset %d: %w", base+uint64(p), err)
		}
		out = append(out, Record{Header: h, Offset: base + uint64(p), Payload: payload})
		p += int(h.Length)
	}
	return out, nil
}
