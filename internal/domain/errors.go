// Package domain defines core business entities and domain errors.
package domain

import "errors"

// Common sentinel errors returned by domain services and repositories.
var (
	ErrNotFound         = errors.New("resource not found")
	ErrInvalidArgument  = errors.New("invalid argument")
	ErrConflict         = errors.New("resource conflict")
	ErrDuplicateEvent   = errors.New("duplicate idempotency key")
	ErrPipelineDisabled = errors.New("pipeline is disabled")
)
