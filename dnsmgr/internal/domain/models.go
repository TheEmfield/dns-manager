package domain

import "errors"

var (
	ErrInvalidAddress    = errors.New("invalid address")
	ErrAlreadyExists     = errors.New("already exists")
	ErrNotFound          = errors.New("not found")
	ErrNoState           = errors.New("no state")
	ErrLimitReached      = errors.New("dns servers limit reached")
	ErrBackupFailed      = errors.New("saving state or backup failed")
	ErrBackupUnavailable = errors.New("backup storage unavailable")
)

type State struct {
	Version uint64   `json:"version"`
	Servers []string `json:"servers"`
}
