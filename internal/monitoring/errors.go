package monitoring

import "errors"

var (
	ErrNotFound       = errors.New("monitoring or product not found")
	ErrDuplicate      = errors.New("monitoring already exists")
	ErrUnavailable    = errors.New("monitoring storage unavailable")
	ErrInvalidInput   = errors.New("invalid monitoring input")
	ErrConflict       = errors.New("monitoring state conflict")
	ErrGroupDuplicate = errors.New("product already in interest group")
)
