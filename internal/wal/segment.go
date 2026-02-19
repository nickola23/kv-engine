package wal

import (
	"fmt"
	"hash/crc32"
	"os"
	"path/filepath"

	"KVengine-NASP/internal/block"
	"KVengine-NASP/pkg/types"
)

// RecordType definise tip fragmenta zapisa (slide 13/14 prezentacije)
type RecordType byte

const (
	RecordTypeFull   RecordType = 1 // Ceo zapis staje u jedan blok
	RecordTypeFirst  RecordType = 2 // Prvi fragment zapisa
	RecordTypeMiddle RecordType = 3 // Srednji fragment zapisa
	RecordTypeLast   RecordType = 4 // Poslednji fragment zapisa
)

const blockHeaderSize = uint64(4 + 2 + 1 + 4)

// generates segment filename based on directory and segment ID
func walSegmentFilename(dir string, id int) string {
	return filepath.Join(dir, fmt.Sprintf("wal_%04d.log", id))
}

// Segment represents one WAL semgent
type Segment struct {
	id           int                    
	path         string                 
	blockSize    uint64                 
	maxBlocks    uint64                 
	curBlocks    uint64                 
	maxLSN       uint64                 
	persisted    bool                   
	blockManager *block.FileBlockManager
}

func (s *Segment) ID() int          { return s.id }
func (s *Segment) MaxLSN() uint64   { return s.maxLSN }
func (s *Segment) CurBlocks() uint64 { return s.curBlocks }
func (s *Segment) Persisted() bool  { return s.persisted }
func (s *Segment) SetPersisted(p bool) { s.persisted = p }

// NewSegment creates a new WAL segment file with the given ID and initializes it.
func NewSegment(dir string, id int, blockSize uint64, maxBlocks uint64, blockManager *block.FileBlockManager) (*Segment, error) {
	path := walSegmentFilename(dir, id)

	file, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR, 0644)
	if err != nil {
		return nil, types.New(types.ErrWAL, "NewSegment", err)
	}
	file.Close()

	return &Segment{
		id:           id,
		path:         path,
		blockSize:    blockSize,
		maxBlocks:    maxBlocks,
		curBlocks:    0,
		maxLSN:       0,
		persisted:    false,
		blockManager: blockManager,
	}, nil
}

// WriteRecord writes a complete Record to the segment, handling fragmentation if necessary.
func (s *Segment) WriteRecord(rec *Record) error {
	data, err := rec.Encode()
	if err != nil {
		return types.New(types.ErrWAL, "WriteRecord.Encode", err)
	}

	maxDataPerBlock := s.blockSize - blockHeaderSize
	dataLen := uint64(len(data))

	var blocksNeeded uint64
	if dataLen <= maxDataPerBlock {
		blocksNeeded = 1
	} else {
		blocksNeeded = (dataLen + maxDataPerBlock - 1) / maxDataPerBlock
	}

	if s.curBlocks+blocksNeeded > s.maxBlocks {
		return types.New(types.ErrWAL, "WriteRecord",
			fmt.Errorf("segment %d: nema dovoljno blokova (potrebno %d, dostupno %d)",
				s.id, blocksNeeded, s.maxBlocks-s.curBlocks))
	}

	// Writing one record or partitioning it into multiple fragments
	offset := uint64(0)
	if dataLen <= maxDataPerBlock {
		if err := s.writeFragment(RecordTypeFull, data); err != nil {
			return err
		}
	} else {
		// FIRST fragment
		if err := s.writeFragment(RecordTypeFirst, data[offset:offset+maxDataPerBlock]); err != nil {
			return err
		}
		offset += maxDataPerBlock

		// MIDDLE fragmenti
		for offset+maxDataPerBlock < dataLen {
			if err := s.writeFragment(RecordTypeMiddle, data[offset:offset+maxDataPerBlock]); err != nil {
				return err
			}
			offset += maxDataPerBlock
		}

		// LAST fragment
		if err := s.writeFragment(RecordTypeLast, data[offset:]); err != nil {
			return err
		}
	}

	// Update maxLSN
	s.maxLSN++

	return nil
}

// writeFragment upisuje jedan fragment u jedan blok segmenta.
//
// Format bloka (slide 13 prezentacije):
//   [CRC(4B)] [Size(2B)] [Type(1B)] [LogNumber(4B)] [Payload...] [Padding(0x00)...]
//
//   CRC      = crc32 nad: Size + Type + LogNumber + Payload
//   Size     = duzina Payload-a u bajtovima (uint16)
//   Type     = FULL/FIRST/MIDDLE/LAST
//   LogNumber = ID segmenta (uint32)
//   Padding  = nula-bajtovi do kraja bloka
func (s *Segment) writeFragment(recordType RecordType, data []byte) error {
	if s.curBlocks >= s.maxBlocks {
		return types.New(types.ErrWAL, "writeFragment", fmt.Errorf("segment %d pun", s.id))
	}

	blockBuf := make([]byte, s.blockSize)
	pos := uint64(0)

	// Pozicija 0-3: rezervisano za CRC (popunjavamo na kraju)
	pos += 4

	// Pozicija 4-5: Size (uint16, little-endian)
	// FIX: Originalni kod koristio je uint32 (4B) za duzinu.
	// Prezentacija eksplicitno koristi 2B za Size polje.
	dataLen := uint16(len(data))
	blockBuf[pos] = byte(dataLen)
	blockBuf[pos+1] = byte(dataLen >> 8)
	pos += 2

	// Pozicija 6: Type (1B)
	blockBuf[pos] = byte(recordType)
	pos++

	// Pozicija 7-10: LogNumber (uint32, little-endian) = ID segmenta
	// FIX: Originalni kod nije imao LogNumber polje.
	// Prezentacija kaze: "Log number = 32bit log file number, so that we can
	// distinguish between records written by the most recent log writer vs a previous one."
	logNum := uint32(s.id)
	blockBuf[pos] = byte(logNum)
	blockBuf[pos+1] = byte(logNum >> 8)
	blockBuf[pos+2] = byte(logNum >> 16)
	blockBuf[pos+3] = byte(logNum >> 24)
	pos += 4

	// Pozicija 11+: Payload (data)
	copy(blockBuf[pos:], data)
	// Ostatak bloka je vec nula (padding) - make inicijalizuje na 0

	// Racunamo CRC nad: Size + Type + LogNumber + Payload (sve posle CRC polja)
	// FIX: Originalni kod nije imao CRC na nivou bloka. Ovo znaci da bi
	// korupcija u Type ili Size polju prosla nezapazeno.
	blockCRC := crc32.ChecksumIEEE(blockBuf[4:]) // sve posle CRC polja
	blockBuf[0] = byte(blockCRC)
	blockBuf[1] = byte(blockCRC >> 8)
	blockBuf[2] = byte(blockCRC >> 16)
	blockBuf[3] = byte(blockCRC >> 24)

	// Upisujemo blok putem BlockManager-a
	if err := s.blockManager.WriteBlock(s.path, block.BlockID(s.curBlocks), blockBuf); err != nil {
		return types.New(types.ErrWAL, "writeFragment.WriteBlock", err)
	}

	s.curBlocks++
	return nil
}

// ReadRecord cita kompletan zapis iz segmenta pocevsi od zadatog indeksa bloka.
// Vraca zapis, broj procitanih blokova, i eventualnu gresku.
func (s *Segment) ReadRecord(startBlock uint64) (*Record, uint64, error) {
	var completeData []byte
	blocksRead := uint64(0)
	currentBlock := startBlock

	for {
		blockData, err := s.blockManager.ReadBlock(s.path, block.BlockID(currentBlock))
		if err != nil {
			return nil, 0, types.New(types.ErrWAL, "ReadRecord.ReadBlock", err)
		}

		if uint64(len(blockData)) < blockHeaderSize {
			return nil, 0, types.New(types.ErrWAL, "ReadRecord",
				fmt.Errorf("blok %d premali (%d B, ocekivano >= %d B)",
					currentBlock, len(blockData), blockHeaderSize))
		}

		// Parsiranje zaglavlja bloka
		// Format: CRC(4B) | Size(2B) | Type(1B) | LogNumber(4B) | Payload...

		// Verifikacija CRC bloka
		// FIX: Originalni kod nije proveravao CRC na nivou bloka.
		storedBlockCRC := uint32(blockData[0]) |
			uint32(blockData[1])<<8 |
			uint32(blockData[2])<<16 |
			uint32(blockData[3])<<24
		computedBlockCRC := crc32.ChecksumIEEE(blockData[4:])
		if storedBlockCRC != computedBlockCRC {
			return nil, 0, types.New(types.ErrCorruptedData, "ReadRecord",
				fmt.Errorf("blok %d: CRC greska (stored=0x%08X, computed=0x%08X)",
					currentBlock, storedBlockCRC, computedBlockCRC))
		}

		// Size (2B, uint16)
		dataLen := uint16(blockData[4]) | uint16(blockData[5])<<8

		// Type (1B)
		recordType := RecordType(blockData[6])

		// LogNumber (4B) - citamo ali ne koristimo za sada (rezervisano za future use)
		// logNum := uint32(blockData[7]) | uint32(blockData[8])<<8 |
		//           uint32(blockData[9])<<16 | uint32(blockData[10])<<24

		// Provera da Size ne prelazi granicu bloka
		maxPayload := uint16(s.blockSize - blockHeaderSize)
		if dataLen > maxPayload {
			return nil, 0, types.New(types.ErrCorruptedData, "ReadRecord",
				fmt.Errorf("blok %d: nevalidan Size=%d (max=%d)", currentBlock, dataLen, maxPayload))
		}

		// Citamo payload
		fragmentData := blockData[blockHeaderSize : blockHeaderSize+uint64(dataLen)]
		completeData = append(completeData, fragmentData...)
		blocksRead++
		currentBlock++

		// Proveravamo da li smo procitali ceo logicki zapis
		if recordType == RecordTypeFull || recordType == RecordTypeLast {
			break
		}

		// Nastavljamo citanje za FIRST i MIDDLE fragmente
		if currentBlock >= s.curBlocks {
			return nil, 0, types.New(types.ErrWAL, "ReadRecord",
				fmt.Errorf("nekompletan zapis: kraj segmenta na bloku %d", currentBlock))
		}
	}

	// Dekodiramo kompletne podatke u Record
	rec, err := Decode(completeData)
	if err != nil {
		return nil, 0, types.New(types.ErrCorruptedData, "ReadRecord.Decode", err)
	}

	return rec, blocksRead, nil
}

// Close zatvara segment (no-op jer BlockManager upravlja file handle-ovima)
func (s *Segment) Close() error {
	return nil
}

// Sync oznacava segment kao persistiran
func (s *Segment) Sync() error {
	s.persisted = true
	return nil
}