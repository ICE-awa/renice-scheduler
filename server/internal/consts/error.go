package consts

import "errors"

var (
	ErrNoIdleWorker = errors.New("no idle workers")
)
