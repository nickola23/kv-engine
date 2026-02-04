package types

// Key-value pair with a timestamp
type Entry struct {
	Key       string
	Value     []byte
	Timestamp int64
}
