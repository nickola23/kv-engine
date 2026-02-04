package wal

import (
	"encoding/binary"
	"hash/crc32"
	"io"

	"KVengine-NASP-dev/pkg/types"
)

/*
WAL Record format (on disk):

| CRC (4 bytes) | Type (1 byte) | Length (4 bytes) | Data (N bytes) |

Record types:
0 = FULL
1 = FIRST
2 = MIDDLE
3 = LAST
*/

const (
	RecordFull   = 0
	RecordFirst  = 1
	RecordMiddle = 2
	RecordLast   = 3
)

// Record represents a single WAL entry
type Record struct {
	Type byte
	Data []byte
	CRC  uint32
}

// NewRecord creates a new Record and calculates its CRC
func NewRecord(t byte, data []byte) *Record {
	crc := crc32.ChecksumIEEE(append([]byte{t}, data...))

	return &Record{
		Type: t,
		Data: data,
		CRC:  crc,
	}
}

// Write serializes the record and writes it to the given io.Writer
func (r *Record) Write(w io.Writer) error {
	// Write CRC
	if err := binary.Write(w, binary.LittleEndian, r.CRC); err != nil {
		return types.New(types.ErrIO, "wal.record.write_crc", err)
	}

	// Write record type
	if err := binary.Write(w, binary.LittleEndian, r.Type); err != nil {
		return types.New(types.ErrIO, "wal.record.write_type", err)
	}

	// Write data length
	length := uint32(len(r.Data))
	if err := binary.Write(w, binary.LittleEndian, length); err != nil {
		return types.New(types.ErrIO, "wal.record.write_length", err)
	}

	// Write actual data
	if _, err := w.Write(r.Data); err != nil {
		return types.New(types.ErrIO, "wal.record.write_data", err)
	}

	return nil
}

// ReadRecord reads a record from the given io.Reader and validates it
func ReadRecord(r io.Reader) (*Record, error) {
	var crc uint32
	var t byte
	var length uint32

	// Read CRC
	if err := binary.Read(r, binary.LittleEndian, &crc); err != nil {
		return nil, types.New(types.ErrIO, "wal.record.read_crc", err)
	}

	// Read record type
	if err := binary.Read(r, binary.LittleEndian, &t); err != nil {
		return nil, types.New(types.ErrIO, "wal.record.read_type", err)
	}

	// Read data length
	if err := binary.Read(r, binary.LittleEndian, &length); err != nil {
		return nil, types.New(types.ErrIO, "wal.record.read_length", err)
	}

	// Read data
	data := make([]byte, length)
	if _, err := io.ReadFull(r, data); err != nil {
		return nil, types.New(types.ErrIO, "wal.record.read_data", err)
	}

	// Validate CRC
	calculated := crc32.ChecksumIEEE(append([]byte{t}, data...))
	if calculated != crc {
		return nil, types.New(
			types.ErrCorruptedData,
			"wal.record.crc_mismatch",
			nil,
		)
	}

	return &Record{
		Type: t,
		Data: data,
		CRC:  crc,
	}, nil
}
