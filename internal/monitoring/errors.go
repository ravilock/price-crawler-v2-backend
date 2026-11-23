package monitoring

import "errors"

var (
	ErrNotFound    = errors.New("monitoring or product not found")
	ErrDuplicate   = errors.New("monitoring already exists")
	ErrUnavailable = errors.New("monitoring storage unavailable")
)
