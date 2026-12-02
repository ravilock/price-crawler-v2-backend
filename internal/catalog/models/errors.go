package models

import "errors"

var ErrRecordMissing = errors.New("collection record not found")
var ErrRequestKeyConflict = errors.New("request key refers to another job")
var ErrJobConflict = errors.New("job conflicts with a saved cycle")
