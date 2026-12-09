package domain

import "errors"

var (
	ErrInvalidAddress = errors.New("invalid address")
	ErrAlreadyExists  = errors.New("already exists")
	ErrNotFound       = errors.New("not found")
)
