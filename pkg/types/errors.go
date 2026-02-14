// This is error model that we will entirely use in project, no other errors should be thrown
package types

type ErrorCode string

// Predefined error codes - add more if needed
const (
	ErrKeyNotFound   ErrorCode = "KEY_NOT_FOUND"
	ErrKeyExpired    ErrorCode = "KEY_EXPIRED"
	ErrCorruptedData ErrorCode = "CORRUPTED_DATA"
	ErrRateLimited   ErrorCode = "RATE_LIMITED"
	ErrInvalidConfig ErrorCode = "INVALID_CONFIG"

	ErrIO           ErrorCode = "IO_ERROR"
	ErrWAL          ErrorCode = "WAL_ERROR"
	ErrSSTable      ErrorCode = "SSTABLE_ERROR"
	ErrMemtable     ErrorCode = "MEMTABLE_ERROR"
	ErrCompaction   ErrorCode = "COMPACTION_ERROR"
	ErrInternal     ErrorCode = "INTERNAL_ERROR"
)

// Formatted error including code, operation and default golang error
type EngineError struct {
	Code ErrorCode // Error code from above ^^^
	Op   string    // Operation where error occurred - custom string
	Err  error     // Wrapped golang error
}

// Returns formatted error string
func (e *EngineError) Error() string {
	if e.Err == nil {
		return string(e.Code)
	}
	return string(e.Code) + ": " + e.Err.Error()
}

// Returns default golang error unwrapped
func (e *EngineError) Unwrap() error {
	return e.Err
}

// Creates a new Error
func New(code ErrorCode, op string, err error) error {
	return &EngineError{
		Code: code,
		Op:   op,
		Err:  err,
	}
}
