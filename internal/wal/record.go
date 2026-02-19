package wal

import (
	"bytes"
	"encoding/binary"
	"hash/crc32"
	"time"
)

// Record represents a single entry in the WAL.
//
//	+----------+--------------+--------------+-----------+------------+-----+-------+
//	| CRC (4B) | Timestamp(8B)| Tombstone(1B)| KeyLen(8B)| ValLen(8B) | Key | Value |
//	+----------+--------------+--------------+-----------+------------+-----+-------+
//
// CRC is calculated over all fields
// CRC = crc32(Timestamp || Tombstone || KeyLen || Key || ValueLen || Value)
type Record struct {
	Key       string
	Value     []byte
	Tombstone bool
	Timestamp time.Time
	CRC       uint32
}

// NewRecord creates a new Record and computes its CRC.
func NewRecord(key string, value []byte, tombstone bool) *Record {
	rec := &Record{
		Key:       key,
		Value:     value,
		Tombstone: tombstone,
		Timestamp: time.Now(),
	}
	rec.CRC = computeRecordCRC(rec.Timestamp, rec.Tombstone, rec.Key, rec.Value)
	return rec
}
// computeRecordCRC calculates CRC32 checksum for a record based on its fields.
func computeRecordCRC(ts time.Time, tombstone bool, key string, value []byte) uint32 {
	h := crc32.NewIEEE()

	// Timestamp (8B little-endian int64)
	var tsBuf [8]byte
	tsNano := ts.UnixNano()
	binary.LittleEndian.PutUint64(tsBuf[:], uint64(tsNano))
	h.Write(tsBuf[:])

	// Tombstone (1B)
	if tombstone {
		h.Write([]byte{1})
	} else {
		h.Write([]byte{0})
	}

	// KeyLen (8B) + Key
	var klBuf [8]byte
	binary.LittleEndian.PutUint64(klBuf[:], uint64(len(key)))
	h.Write(klBuf[:])
	h.Write([]byte(key))

	// ValueLen (8B) + Value
	var vlBuf [8]byte
	binary.LittleEndian.PutUint64(vlBuf[:], uint64(len(value)))
	h.Write(vlBuf[:])
	h.Write(value)

	return h.Sum32()
}
// Encode serializes the Record into a byte slice following the defined format.
func (r *Record) Encode() ([]byte, error) {
	buf := new(bytes.Buffer)

	// 1. CRC (4B)
	crc := computeRecordCRC(r.Timestamp, r.Tombstone, r.Key, r.Value)
	if err := binary.Write(buf, binary.LittleEndian, crc); err != nil {
		return nil, err
	}

	// 2. Timestamp (8B)
	if err := binary.Write(buf, binary.LittleEndian, r.Timestamp.UnixNano()); err != nil {
		return nil, err
	}

	// 3. Tombstone (1B)
	tombstoneByte := byte(0)
	if r.Tombstone {
		tombstoneByte = 1
	}
	if err := binary.Write(buf, binary.LittleEndian, tombstoneByte); err != nil {
		return nil, err
	}

	// 4. KeyLen (8B)
	if err := binary.Write(buf, binary.LittleEndian, uint64(len(r.Key))); err != nil {
		return nil, err
	}

	// 5. ValueLen (8B)
	if err := binary.Write(buf, binary.LittleEndian, uint64(len(r.Value))); err != nil {
		return nil, err
	}

	// 6. Key
	buf.Write([]byte(r.Key))

	// 7. Value
	buf.Write(r.Value)

	return buf.Bytes(), nil
}

// Decode deserializes a byte slice into a Record, verifying the CRC and structure.
func Decode(data []byte) (*Record, error) {
	const fixedHeaderSize = 29
	if len(data) < fixedHeaderSize {
		return nil, errCorruptedRecord
	}

	buf := bytes.NewReader(data)
	rec := &Record{}

	// 1. CRC (4B)
	var storedCRC uint32
	if err := binary.Read(buf, binary.LittleEndian, &storedCRC); err != nil {
		return nil, err
	}

	// 2. Timestamp (8B)
	var tsNano int64
	if err := binary.Read(buf, binary.LittleEndian, &tsNano); err != nil {
		return nil, err
	}
	rec.Timestamp = time.Unix(0, tsNano)

	// 3. Tombstone (1B)
	var tombstoneByte byte
	if err := binary.Read(buf, binary.LittleEndian, &tombstoneByte); err != nil {
		return nil, err
	}
	rec.Tombstone = tombstoneByte == 1

	// 4. KeyLen (8B)
	var keyLen uint64
	if err := binary.Read(buf, binary.LittleEndian, &keyLen); err != nil {
		return nil, err
	}

	// 5. ValueLen (8B)
	var valLen uint64
	if err := binary.Read(buf, binary.LittleEndian, &valLen); err != nil {
		return nil, err
	}

	if uint64(buf.Len()) < keyLen+valLen {
		return nil, errCorruptedRecord
	}

	// 6. Key
	keyBytes := make([]byte, keyLen)
	if _, err := buf.Read(keyBytes); err != nil {
		return nil, err
	}
	rec.Key = string(keyBytes)

	// 7. Value
	valBytes := make([]byte, valLen)
	if _, err := buf.Read(valBytes); err != nil {
		return nil, err
	}
	rec.Value = valBytes
	rec.CRC = storedCRC

	// CRC verification
	expectedCRC := computeRecordCRC(rec.Timestamp, rec.Tombstone, rec.Key, rec.Value)
	if expectedCRC != storedCRC {
		return nil, errCRC
	}

	return rec, nil
}

var errCRC = &CRCError{}
var errCorruptedRecord = &CorruptedRecordError{}

type CRCError struct{}
func (e *CRCError) Error() string { return "crc mismatch" }

type CorruptedRecordError struct{}
func (e *CorruptedRecordError) Error() string { return "corrupted record: invalid structure" }