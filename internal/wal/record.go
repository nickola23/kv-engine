package wal

import (
	"bytes"
	"encoding/binary"
	"hash/crc32"
	"time"
)

// Record represents a single entry in the WAL
type Record struct {
	Key       string    // Key of the record
	Value     []byte    // Value associated with the key
	Tombstone bool      // Tombstone flag for deletions
	Timestamp time.Time // Time when the record was created
	CRC       uint32    // CRC32 checksum of the Value for integrity check
}

// NewRecord creates a new WAL record and computes its CRC
func NewRecord(key string, value []byte, tombstone bool) *Record {
	rec := &Record{
		Key:       key,
		Value:     value,
		Tombstone: tombstone,
		Timestamp: time.Now(), // capture current time
	}
	rec.CRC = crc32.ChecksumIEEE(value) // calculate CRC32 checksum
	return rec
}

// Encode serializes the Record into a byte slice for writing into a segment
func (r *Record) Encode() ([]byte, error) {
	buf := new(bytes.Buffer)

	// --- Encode Key ---
	keyLen := uint64(len(r.Key)) // write key length as uint64
	if err := binary.Write(buf, binary.LittleEndian, keyLen); err != nil {
		return nil, err
	}
	buf.Write([]byte(r.Key)) // write key bytes

	// --- Encode Tombstone ---
	tombstoneByte := byte(0)
	if r.Tombstone {
		tombstoneByte = byte(1)
	}
	if err := binary.Write(buf, binary.LittleEndian, tombstoneByte); err != nil {
		return nil, err
	}

	// --- Encode Timestamp ---
	ts := r.Timestamp.UnixNano() // store timestamp as int64 in nanoseconds
	if err := binary.Write(buf, binary.LittleEndian, ts); err != nil {
		return nil, err
	}

	// --- Encode Value ---
	valLen := uint64(len(r.Value)) // write value length
	if err := binary.Write(buf, binary.LittleEndian, valLen); err != nil {
		return nil, err
	}
	buf.Write(r.Value) // write value bytes

	// --- Encode CRC ---
	if err := binary.Write(buf, binary.LittleEndian, r.CRC); err != nil {
		return nil, err
	}

	return buf.Bytes(), nil
}

// Decode reconstructs a Record from a byte slice
func Decode(data []byte) (*Record, error) {
	buf := bytes.NewReader(data)
	rec := &Record{}

	// --- Decode Key ---
	var keyLen uint64
	if err := binary.Read(buf, binary.LittleEndian, &keyLen); err != nil {
		return nil, err
	}
	keyBytes := make([]byte, keyLen)
	if _, err := buf.Read(keyBytes); err != nil {
		return nil, err
	}
	rec.Key = string(keyBytes)

	// --- Decode Tombstone ---
	var tombstoneByte byte
	if err := binary.Read(buf, binary.LittleEndian, &tombstoneByte); err != nil {
		return nil, err
	}
	rec.Tombstone = tombstoneByte == 1

	// --- Decode Timestamp ---
	var ts int64
	if err := binary.Read(buf, binary.LittleEndian, &ts); err != nil {
		return nil, err
	}
	rec.Timestamp = time.Unix(0, ts)

	// --- Decode Value ---
	var valLen uint64
	if err := binary.Read(buf, binary.LittleEndian, &valLen); err != nil {
		return nil, err
	}
	valBytes := make([]byte, valLen)
	if _, err := buf.Read(valBytes); err != nil {
		return nil, err
	}
	rec.Value = valBytes

	// --- Decode CRC ---
	if err := binary.Read(buf, binary.LittleEndian, &rec.CRC); err != nil {
		return nil, err
	}

	// --- Check CRC ---
	if crc32.ChecksumIEEE(rec.Value) != rec.CRC {
		return nil, errCRC // return error if CRC does not match
	}

	return rec, nil
}

// errCRC is returned when CRC check fails
var errCRC = &CRCError{}

// CRCError represents a CRC mismatch error
type CRCError struct{}

// Error implements the error interface
func (e *CRCError) Error() string { return "crc mismatch" }
