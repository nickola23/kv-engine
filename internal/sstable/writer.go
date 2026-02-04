package sstable

import (
	"KVengine-NASP/pkg/types"
	"encoding/binary"
	"os"
)

type Writer struct {
	file *os.File
}

func NewWriter(path string) (*Writer, error) {
	f, err := os.Create(path)
	if err != nil {
		return nil, err
	}
	return &Writer{file: f}, nil
}

func (w *Writer) Write(record types.Record) (int64, error) {
	offset, err := w.file.Seek(0, os.SEEK_CUR)
	if err != nil {
		return 0, err
	}
	if err := writeString(w.file, record.Key); err != nil {
		return 0, err
	}
	if err := writeBytes(w.file, record.Value); err != nil {
		return 0, err
	}
	return offset, nil
}

func writeString(f *os.File, s string) error {
	if err := binary.Write(f, binary.LittleEndian, uint32(len(s))); err != nil {
		return err
	}
	_, err := f.Write([]byte(s))
	return err
}

func writeBytes(f *os.File, b []byte) error {
	if err := binary.Write(f, binary.LittleEndian, uint32(len(b))); err != nil {
		return err
	}
	_, err := f.Write(b)
	return err
}

func (w *Writer) Close() error {
	return w.file.Close()
}
