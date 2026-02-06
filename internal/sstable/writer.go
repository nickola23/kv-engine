package sstable

import (
	"KVengine-NASP/internal/config"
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

func Flush(records []types.Record, cfg config.Config) error {
	// Data
	dataWriter, err := NewDataWriter(cfg.Paths.SSTableDir+"/data", cfg.SSTable.BlockSizeKB)
	if err != nil {
		return err
	}
	defer dataWriter.Close()

	// Index
	indexWriter, err := NewIndexWriter(cfg.Paths.SSTableDir + "/index")
	if err != nil {
		return err
	}
	defer indexWriter.Close()

	// Summary
	summaryWriter, err := NewSummaryWriter(cfg.Paths.SSTableDir+"/summary", cfg.SSTable.SummaryStep)
	if err != nil {
		return err
	}
	defer summaryWriter.Close()

	// Bloom
	//bloom := NewBloomFilter(len(records))

	// Write records
	for _, rec := range records {
		offset, err := dataWriter.Write(rec)
		if err != nil {
			return err
		}

		if err := indexWriter.Write(rec.Key, offset); err != nil {
			return err
		}

		if err := summaryWriter.MaybeWrite(rec.Key, offset); err != nil {
			return err
		}

		//bloom.Add(rec.Key)
	}

	/* Merkle
	merkle, err := BuildMerkleFromData(cfg.Paths.SSTableDir + "/data")
	if err != nil {
		return err
	}
	if err := merkle.WriteTo(cfg.Paths.SSTableDir + "/data.merkle"); err != nil {
		return err
	}*/

	// Bloom persist
	//return bloom.WriteTo(cfg.Paths.SSTableDir + "/filter")
	return nil
}
