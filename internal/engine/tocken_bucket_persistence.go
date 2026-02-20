// internal/engine/token_bucket_persistence.go
package engine

import (
	"KVengine-NASP/internal/rate"
	"KVengine-NASP/internal/wal"
	"KVengine-NASP/pkg/types"
	"fmt"
	"time"
)

// Rezervisani ključ pod kojim se čuva stanje token bucketa u sistemu.
// Ovaj ključ je skriven od korisnika — ne sme biti vidljiv ni menjiv
// kroz standardne GET/PUT/DELETE/scan operacije.
const tokenBucketKey = "__sys::rate_limiter__"

// isSystemKey vraća true ako je ključ rezervisan za internu upotrebu sistema.
// Poziva se u svim javnim operacijama (Get, Put, Delete, scan-ovi) da bi se
// zabranio direktan pristup sistemskim zapisima.
func isSystemKey(key string) bool {
	return len(key) >= 7 && key[:7] == "__sys::"
	// Prefiks "__sys::" pokriva tokenBucketKey i eventualne buduće sistemske ključeve
	// kao što su probabilistički metapodaci itd.
}

// saveTokenBucket serijalizuje trenutno stanje token bucketa i upisuje ga
// u sistem kao običan zapis, zaobilazeći rate limiter (da ne bi trošio token
// samo za čuvanje svog stanja) i proveru sistemskih ključeva.
func (e *KVEngine) saveTokenBucket() error {
	if e.rateLimiter == nil {
		return nil
	}

	// Type assertion — rateLimiter mora biti *rate.TokenBucket da bismo mogli serijalizovati
	tb, ok := e.rateLimiter.(*rate.TokenBucket)
	if !ok {
		// Korisnik je postavio custom rate limiter — ne znamo kako da ga serijalizujemo
		return nil
	}

	data, err := tb.Serialize()
	if err != nil {
		return types.New(types.ErrInternal, "saveTokenBucket", fmt.Errorf("serialize failed: %w", err))
	}

	// Direktno upisujemo u memtable, zaobilazeći javni Put (koji bi proveravao isSystemKey)
	return e.internalPut(tokenBucketKey, data)
}

// loadTokenBucket pokušava da učita prethodno sačuvano stanje token bucketa iz sistema.
// Poziva se pri inicijalizaciji, nakon WAL replay-a.
// Ako zapis ne postoji ili je oštećen, koristi se sveže stanje (capacity = pun bucket).
func (e *KVEngine) loadTokenBucket() error {
	if !e.config.RateLimit.Enabled {
		return nil
	}

	data, err := e.internalGet(tokenBucketKey)
	if err != nil {
		// Zapis ne postoji (prvi start) — normalna situacija, ne vraćamo grešku
		return fmt.Errorf("tocken_bucket not found")
	}

	tb := &rate.TokenBucket{}
	if err := tb.Deserialize(data); err != nil {
		// Oštećen zapis — logujemo upozorenje i nastavljamo sa svežim bucketom
		fmt.Printf("WARNING: token bucket state corrupted, starting fresh: %v\n", err)
		return nil
	}
	
	tb.SetRefillInterval(time.Duration(e.config.RateLimit.RefillIntervalMs)*time.Millisecond)
	e.rateLimiter = tb
	return nil
}

// internalPut upisuje ključ-vrednost direktno u aktivni memtable i WAL,
// bez provere rate limita i bez provere sistemskih ključeva.
// Koristi se isključivo za interne sistemske zapise.
func (e *KVEngine) internalPut(key string, value []byte) error {
	walRecord := wal.NewRecord(key, value, false)
	if err := e.wal.Append(walRecord); err != nil {
		return types.New(types.ErrWAL, "internalPut", fmt.Errorf("WAL append failed: %w", err))
	}

	if e.activeMemtable.IsFull() {
		if err := e.performFlush(); err != nil {
			return types.New(types.ErrInternal, "internalPut", fmt.Errorf("flush failed: %w", err))
		}
	}

	return e.activeMemtable.Put(key, value, false, 0)
}

// internalGet čita vrednost direktno iz memtable-a i LSM stabla,
// bez provere rate limita i bez provere sistemskih ključeva.
func (e *KVEngine) internalGet(key string) ([]byte, error) {
	// Proveravamo aktivni memtable
	if record, found := e.activeMemtable.Get(key); found {
		if record.Tombstone {
			return nil, types.New(types.ErrKeyNotFound, "internalGet", nil)
		}
		return record.Value, nil
	}

	// Proveravamo immutable memtable-e (od najnovijeg ka najstarijem)
	for i := len(e.immutableMemtables) - 1; i >= 0; i-- {
		if record, found := e.immutableMemtables[i].Get(key); found {
			if record.Tombstone {
				return nil, types.New(types.ErrKeyNotFound, "internalGet", nil)
			}
			return record.Value, nil
		}
	}

	// Proveravamo LSM stablo (SSTables)
	record, found, err := e.lsmTree.Search(key)
	if err != nil {
		return nil, err
	}
	if !found || record.Tombstone {
		return nil, types.New(types.ErrKeyNotFound, "internalGet", nil)
	}

	return record.Value, nil
}