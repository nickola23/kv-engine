package wal

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"

	"KVengine-NASP/internal/sstable/encoding"
	"KVengine-NASP/pkg/types"
)

// RecordKind distinguishes the logical operation stored in a WAL record.
type RecordKind byte

const (
	KindPut    RecordKind = 1
	KindDelete RecordKind = 2
	KindBatch  RecordKind = 3 // several puts/deletes applied atomically
)

// Record represents a single logical entry in the WAL.
//
//	+----------+--------------+---------+---------+------------+------------+-----+-------+
//	| CRC (4B) | Timestamp(8B)| Kind(1B)| TTL(8B) | KeyLen(8B) | ValLen(8B) | Key | Value |
//	+----------+--------------+---------+---------+------------+------------+-----+-------+
//
// CRC = crc32 over every byte that follows the CRC field.
//
// A batch record has an empty key; its value holds the encoded operations:
//
//	uvarint(count) { kind(1B) uvarint(ts) uvarint(ttl) uvarint(keyLen) key uvarint(valLen) value }*
type Record struct {
	Kind      RecordKind
	Key       string
	Value     []byte
	Timestamp int64 // unix nanoseconds
	TTL       int64 // nanoseconds, 0 = no expiry
	Batch     []types.Record
}

const recordHeaderSize = 4 + 8 + 1 + 8 + 8 + 8

// NewRecord creates a put (tombstone=false) or delete (tombstone=true) record.
func NewRecord(key string, value []byte, tombstone bool, timestamp int64, ttl int64) *Record {
	kind := KindPut
	if tombstone {
		kind = KindDelete
		value = nil
		ttl = 0
	}
	return &Record{Kind: kind, Key: key, Value: value, Timestamp: timestamp, TTL: ttl}
}

// NewBatchRecord creates a record that atomically carries several operations.
func NewBatchRecord(records []types.Record, timestamp int64) *Record {
	return &Record{Kind: KindBatch, Timestamp: timestamp, Batch: records}
}

// Records expands the WAL record into the memtable records it represents.
func (r *Record) Records() []types.Record {
	switch r.Kind {
	case KindBatch:
		out := make([]types.Record, len(r.Batch))
		copy(out, r.Batch)
		return out
	case KindDelete:
		return []types.Record{{Key: r.Key, Tombstone: true, Timestamp: r.Timestamp}}
	default:
		return []types.Record{{Key: r.Key, Value: r.Value, Timestamp: r.Timestamp, TTL: r.TTL}}
	}
}

func encodeBatch(records []types.Record) []byte {
	var buf bytes.Buffer
	_ = encoding.EncodeUvarint(&buf, uint64(len(records)))
	for _, rec := range records {
		kind := KindPut
		value := rec.Value
		ttl := rec.TTL
		if rec.Tombstone {
			kind = KindDelete
			value = nil
			ttl = 0
		}
		buf.WriteByte(byte(kind))
		_ = encoding.EncodeUvarint(&buf, uint64(rec.Timestamp))
		_ = encoding.EncodeUvarint(&buf, uint64(ttl))
		_ = encoding.EncodeUvarint(&buf, uint64(len(rec.Key)))
		buf.WriteString(rec.Key)
		_ = encoding.EncodeUvarint(&buf, uint64(len(value)))
		buf.Write(value)
	}
	return buf.Bytes()
}

func decodeBatch(data []byte) ([]types.Record, error) {
	r := bytes.NewReader(data)
	count, err := encoding.DecodeUvarint(r)
	if err != nil {
		return nil, err
	}
	if count > uint64(len(data)) {
		return nil, errors.New("batch count larger than payload")
	}
	out := make([]types.Record, 0, count)
	for i := uint64(0); i < count; i++ {
		kindByte, err := r.ReadByte()
		if err != nil {
			return nil, err
		}
		ts, err := encoding.DecodeUvarint(r)
		if err != nil {
			return nil, err
		}
		ttl, err := encoding.DecodeUvarint(r)
		if err != nil {
			return nil, err
		}
		key, err := readLenPrefixed(r)
		if err != nil {
			return nil, err
		}
		value, err := readLenPrefixed(r)
		if err != nil {
			return nil, err
		}
		rec := types.Record{Key: string(key), Timestamp: int64(ts)}
		switch RecordKind(kindByte) {
		case KindPut:
			rec.Value = value
			rec.TTL = int64(ttl)
		case KindDelete:
			rec.Tombstone = true
		default:
			return nil, fmt.Errorf("invalid batch entry kind %d", kindByte)
		}
		out = append(out, rec)
	}
	return out, nil
}

func readLenPrefixed(r *bytes.Reader) ([]byte, error) {
	n, err := encoding.DecodeUvarint(r)
	if err != nil {
		return nil, err
	}
	if n > uint64(r.Len()) {
		return nil, errors.New("length exceeds payload")
	}
	b := make([]byte, n)
	if _, err := r.Read(b); err != nil && n > 0 {
		return nil, err
	}
	return b, nil
}

// Encode serializes the Record into a byte slice following the defined format.
func (r *Record) Encode() ([]byte, error) {
	value := r.Value
	key := r.Key
	if r.Kind == KindBatch {
		value = encodeBatch(r.Batch)
		key = ""
	}
	if r.Kind != KindPut && r.Kind != KindDelete && r.Kind != KindBatch {
		return nil, types.New(types.ErrWAL, "wal.Record.Encode", fmt.Errorf("invalid record kind %d", r.Kind))
	}

	buf := make([]byte, recordHeaderSize+len(key)+len(value))
	binary.LittleEndian.PutUint64(buf[4:12], uint64(r.Timestamp))
	buf[12] = byte(r.Kind)
	binary.LittleEndian.PutUint64(buf[13:21], uint64(r.TTL))
	binary.LittleEndian.PutUint64(buf[21:29], uint64(len(key)))
	binary.LittleEndian.PutUint64(buf[29:37], uint64(len(value)))
	copy(buf[recordHeaderSize:], key)
	copy(buf[recordHeaderSize+len(key):], value)

	binary.LittleEndian.PutUint32(buf[0:4], crc32.ChecksumIEEE(buf[4:]))
	return buf, nil
}

// Decode deserializes a byte slice into a Record, verifying the CRC and structure.
func Decode(data []byte) (*Record, error) {
	op := "wal.Decode"
	if len(data) < recordHeaderSize {
		return nil, types.New(types.ErrCorruptedData, op, errors.New("record shorter than header"))
	}

	storedCRC := binary.LittleEndian.Uint32(data[0:4])
	keyLen := binary.LittleEndian.Uint64(data[21:29])
	valLen := binary.LittleEndian.Uint64(data[29:37])
	body := uint64(len(data) - recordHeaderSize)
	if keyLen > body || valLen > body || keyLen+valLen != body {
		return nil, types.New(types.ErrCorruptedData, op, errors.New("invalid key/value length"))
	}
	if crc32.ChecksumIEEE(data[4:]) != storedCRC {
		return nil, types.New(types.ErrCorruptedData, op, errors.New("crc mismatch"))
	}

	rec := &Record{
		Timestamp: int64(binary.LittleEndian.Uint64(data[4:12])),
		Kind:      RecordKind(data[12]),
		TTL:       int64(binary.LittleEndian.Uint64(data[13:21])),
		Key:       string(data[recordHeaderSize : recordHeaderSize+keyLen]),
	}
	value := make([]byte, valLen)
	copy(value, data[recordHeaderSize+keyLen:])

	switch rec.Kind {
	case KindPut:
		rec.Value = value
	case KindDelete:
	case KindBatch:
		batch, err := decodeBatch(value)
		if err != nil {
			return nil, types.New(types.ErrCorruptedData, op, fmt.Errorf("batch payload: %w", err))
		}
		rec.Batch = batch
	default:
		return nil, types.New(types.ErrCorruptedData, op, fmt.Errorf("unknown record kind %d", rec.Kind))
	}
	return rec, nil
}
