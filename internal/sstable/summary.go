package sstable

import (
	"encoding/binary"
	"os"
)

type SummaryEntry struct {
	Key         string
	IndexOffset int64
}

type SummaryWriter struct {
	file  *os.File
	step  int
	count int
}

type SummaryReader struct {
	file *os.File
}

func NewSummaryWriter(path string, step int) (*SummaryWriter, error) {
	f, err := os.Create(path)
	if err != nil {
		return nil, err
	}
	return &SummaryWriter{file: f, step: step}, nil
}

func (w *SummaryWriter) MaybeWrite(key string, indexOffset int64) error {
	if w.count%w.step == 0 {
		if err := writeString(w.file, key); err != nil {
			return err
		}
		if err := binary.Write(w.file, binary.LittleEndian, indexOffset); err != nil {
			return err
		}
	}
	w.count++
	return nil
}

func (w *SummaryWriter) Close() error {
	return w.file.Close()
}

func NewSummaryReader(path string) (*SummaryReader, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	return &SummaryReader{file: f}, nil
}

func (r *SummaryReader) Read() (SummaryEntry, error) {
	key, err := readString(r.file)
	if err != nil {
		return SummaryEntry{}, err
	}
	var offset int64
	if err := binary.Read(r.file, binary.LittleEndian, &offset); err != nil {
		return SummaryEntry{}, err
	}
	return SummaryEntry{Key: key, IndexOffset: offset}, nil
}

func (r *SummaryReader) Close() error {
	return r.file.Close()
}
