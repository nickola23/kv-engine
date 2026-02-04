package sstable

import (
	"encoding/binary"
	"os"
)

type IndexEntry struct {
	Key    string
	Offset int64
}

type IndexWriter struct {
	file *os.File
}

type IndexReader struct {
	file *os.File
}

func NewIndexWriter(path string) (*IndexWriter, error) {
	f, err := os.Create(path)
	if err != nil {
		return nil, err
	}
	return &IndexWriter{file: f}, nil
}

func (w *IndexWriter) Write(key string, offset int64) error {
	if err := writeString(w.file, key); err != nil {
		return err
	}
	return binary.Write(w.file, binary.LittleEndian, offset)
}

func (w *IndexWriter) Close() error {
	return w.file.Close()
}

func NewIndexReader(path string) (*IndexReader, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	return &IndexReader{file: f}, nil
}

func (r *IndexReader) Read() (IndexEntry, error) {
	key, err := readString(r.file)
	if err != nil {
		return IndexEntry{}, err
	}
	var offset int64
	if err := binary.Read(r.file, binary.LittleEndian, &offset); err != nil {
		return IndexEntry{}, err
	}
	return IndexEntry{Key: key, Offset: offset}, nil
}

func (r *IndexReader) Close() error {
	return r.file.Close()
}
