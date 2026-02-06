package sstable

import (
	"KVengine-NASP/pkg/types"
	"encoding/binary"
	"io"
	"os"
)

type Reader struct {
	file *os.File
}

func NewReader(path string) (*Reader, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	return &Reader{file: f}, nil
}

func (r *Reader) Read() (types.Record, error) {
	key, err := readString(r.file)
	if err != nil {
		return types.Record{}, err
	}
	value, err := readBytes(r.file)
	if err != nil {
		return types.Record{}, err
	}
	return types.Record{Key: key, Value: value}, nil
}

func readString(f *os.File) (string, error) {
	var size uint32
	if err := binary.Read(f, binary.LittleEndian, &size); err != nil {
		return "", err
	}
	buf := make([]byte, size)
	if _, err := io.ReadFull(f, buf); err != nil {
		return "", err
	}
	return string(buf), nil
}

func readBytes(f *os.File) ([]byte, error) {
	var size uint32
	if err := binary.Read(f, binary.LittleEndian, &size); err != nil {
		return nil, err
	}
	buf := make([]byte, size)
	if _, err := io.ReadFull(f, buf); err != nil {
		return nil, err
	}
	return buf, nil
}

func (r *Reader) Close() error {
	return r.file.Close()
}
