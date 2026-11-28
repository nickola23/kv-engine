// This is error model that we will entirely use in project, no other errors should be thrown
package types

import "errors"

type ErrorCode string

// Predefined error codes - add more if needed
const (
	ErrKeyNotFound   ErrorCode = "KEY_NOT_FOUND"
	ErrKeyExpired    ErrorCode = "KEY_EXPIRED"
	ErrCorruptedData ErrorCode = "CORRUPTED_DATA"
	ErrRateLimited   ErrorCode = "RATE_LIMITED"
	ErrInvalidConfig ErrorCode = "INVALID_CONFIG"
	ErrInvalidArg    ErrorCode = "INVALID_ARGUMENT"
	ErrReservedKey   ErrorCode = "RESERVED_KEY"
	ErrIteratorDone  ErrorCode = "ITERATOR_DONE"

	ErrIO         ErrorCode = "IO_ERROR"
	ErrWAL        ErrorCode = "WAL_ERROR"
	ErrSSTable    ErrorCode = "SSTABLE_ERROR"
	ErrMemtable   ErrorCode = "MEMTABLE_ERROR"
	ErrCompaction ErrorCode = "COMPACTION_ERROR"
	ErrBackup     ErrorCode = "BACKUP_ERROR"
	ErrInternal   ErrorCode = "INTERNAL_ERROR"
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

// CodeOf returns the code of the outermost EngineError in the chain.
func CodeOf(err error) (ErrorCode, bool) {
	var ee *EngineError
	if errors.As(err, &ee) {
		return ee.Code, true
	}
	return "", false
}

// HasCode reports whether any EngineError in the chain carries the given code.
func HasCode(err error, code ErrorCode) bool {
	for err != nil {
		var ee *EngineError
		if !errors.As(err, &ee) {
			return false
		}
		if ee.Code == code {
			return true
		}
		err = ee.Err
	}
	return false
}
