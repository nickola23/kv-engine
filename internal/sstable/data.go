package sstable

import (
	"KVengine-NASP/internal/sstable/encoding"
	"KVengine-NASP/pkg/types"
	"bytes"
	"os"
)

type DataWriter struct {
	file        *os.File
	blockSize   int
	buffer      bytes.Buffer
	prevKey     string
	recordCount int
}

func NewDataWriter(path string, blockSizeKB int) (*DataWriter, error) {
	f, err := os.Create(path)
	if err != nil {
		return nil, err
	}
	return &DataWriter{
		file:      f,
		blockSize: blockSizeKB * 1024,
	}, nil
}

func (w *DataWriter) Write(rec types.Record) (int64, error) {
	offset, err := w.file.Seek(0, os.SEEK_CUR) // block offset
	if err != nil {
		return 0, err
	}

	if rec.Tombstone { // tombstone
		w.buffer.WriteByte(1)
	} else {
		w.buffer.WriteByte(0)
	}

	if err := encoding.EncodeDelta(&w.buffer, w.prevKey, rec.Key); err != nil { // key (delta)
		return 0, err
	}
	w.prevKey = rec.Key

	if err := encoding.EncodeUvarint(&w.buffer, uint64(len(rec.Value))); err != nil { // value length
		return 0, err
	}
	w.buffer.Write(rec.Value)
	w.recordCount++

	if w.buffer.Len() >= w.blockSize { // flush if block is full
		if err := w.flushBlock(); err != nil {
			return 0, err
		}
	}
	return offset, nil
}

func (w *DataWriter) flushBlock() error {
	if w.recordCount == 0 {
		return nil
	}
	var raw bytes.Buffer

	if err := encoding.EncodeUvarint(&raw, uint64(w.recordCount)); err != nil { // record count
		return err
	}
	raw.Write(w.buffer.Bytes())

	compressed, err := encoding.Compress(raw.Bytes()) // compress block
	if err != nil {
		return err
	}

	if err := encoding.EncodeUvarint(w.file, uint64(len(compressed))); err != nil { // write block size
		return err
	}

	if _, err := w.file.Write(compressed); err != nil { // write block data
		return err
	}

	// reset
	w.buffer.Reset()
	w.recordCount = 0
	w.prevKey = ""
	return nil
}

func (w *DataWriter) Close() error {
	if err := w.flushBlock(); err != nil {
		return err
	}
	return w.file.Close()
}
