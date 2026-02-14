package types

// Key-value pair with tombstone and timestamp
type Record struct {
	Key       string
	Value     []byte
	Tombstone bool
	Timestamp int64
	TTL       int64
}
