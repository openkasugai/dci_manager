package controller

import "fmt"

type DBError struct {
	Message string
	RawErr  error
}

func (e *DBError) Error() string {
	return fmt.Sprintf("%s: %v", e.Message, e.RawErr)
}

func (e *DBError) Unwrap() error {
	return e.RawErr
}

func NewDBError(rawErr error, message string) *DBError {
	return &DBError{
		Message: message,
		RawErr:  rawErr,
	}
}

func NewDBErrorf(rawErr error, format string, args ...any) *DBError {
	return &DBError{
		Message: fmt.Sprintf(format, args...),
		RawErr:  rawErr,
	}
}
