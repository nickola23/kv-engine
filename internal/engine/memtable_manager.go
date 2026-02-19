// internal/engine/memtable_manager.go
package engine

import (
	"KVengine-NASP/internal/memtable"
	"KVengine-NASP/pkg/types"
	"fmt"
)

// rotateMemtable se poziva kada se aktiva memtable popuni.
// Aktiva postaje immutable (read-only), a nova prazna memtable postaje aktiva.
// Vraća true ako treba da se uradi flush na disk (sve N tabele su pune).
func (e *KVEngine) rotateMemtable() bool {
	// Aktiva prelazi u immutable listu
	e.immutableMemtables = append(e.immutableMemtables, e.activeMemtable)
	// Nova prazna tabela postaje aktiva
	e.activeMemtable = memtable.New(e.config.Memtable)

	// Flush se radi tek kada imamo TableCount immutable tabela
	// (što znači da je N-ta tabela upravo postala immutable, tj. sve N su pune)
	return len(e.immutableMemtables) >= e.config.Memtable.TableCount
}

// flushOldestImmutable uzima najstariju immutable memtable, flushuje je na disk,
// a zatim je čisti iz memorije.
func (e *KVEngine) flushOldestImmutable() error {
	if len(e.immutableMemtables) == 0 {
		return nil
	}

	// Uzimamo najstariju immutable tabelu (FIFO redosled)
	oldest := e.immutableMemtables[0]

	// Dohvatamo zapise — Flush() samo čita, ne briše podatke
	records, err := oldest.Flush()
	if err != nil {
		return types.New(types.ErrMemtable, "engine.flushOldestImmutable", fmt.Errorf("memtable flush failed: %w", err))
	}

	if len(records) == 0 {
		// Nema šta da se flushuje, samo uklonimo iz liste
		e.immutableMemtables = e.immutableMemtables[1:]
		return nil
	}

	// Upisujemo SSTable na disk
	sstHandle, err := e.sstableWriter.Write(records)
	if err != nil {
		return types.New(types.ErrSSTable, "flushOldestImmutable", fmt.Errorf("SSTable write failed: %w", err))
	}

	// Umetamo u LSM stablo
	if err := e.lsmTree.Insert(sstHandle); err != nil {
		return types.New(types.ErrCompaction, "flushOldestImmutable", fmt.Errorf("LSM insert failed: %w", err))
	}

	// Tek sada kada su podaci sigurno na disku, brišemo iz memorije
	oldest.Clear()
	e.immutableMemtables = e.immutableMemtables[1:]

	// Truncate WAL jer su podaci persistovani
	if len(e.wal.Segments()) > 0 {
		activeSeg := e.wal.ActiveSeg()
		if activeSeg != nil && activeSeg.MaxLSN() > 0 {
			activeSeg.SetPersisted(true)
			if err := e.wal.Truncate(activeSeg.MaxLSN()); err != nil {
				fmt.Printf("WAL truncate warning: %v\n", err)
			}
		}
	}

	// Proveravamo kompakciju
	if err := e.lsmTree.Compact(); err != nil {
		fmt.Printf("Compaction warning: %v\n", err)
	}

	return nil
}

// performFlush se poziva kada se aktiva memtable popuni.
// Rotira memtable i, ako su sve N tabele pune, flushuje najstariju na disk.
func (e *KVEngine) performFlush() error {
	shouldFlush := e.rotateMemtable()

	if !shouldFlush {
		// Još uvek nema dovoljno immutable tabela — čekamo da se popune sve N
		return nil
	}

	return e.flushOldestImmutable()
}

// performFinalFlush se poziva pri zatvaranju engine-a da isprazni sve preostale tabele.
func (e *KVEngine) performFinalFlush() error {
	// Najpre rotiramo aktivnu (ako ima podataka)
	if e.activeMemtable.Size() > 0 {
		e.immutableMemtables = append(e.immutableMemtables, e.activeMemtable)
		e.activeMemtable = memtable.New(e.config.Memtable)
	}

	// Flushujemo sve preostale immutable tabele
	for len(e.immutableMemtables) > 0 {
		if err := e.flushOldestImmutable(); err != nil {
			return err
		}
	}

	return nil
}