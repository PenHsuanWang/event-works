package bootstrap

import (
	"errors"
	"fmt"

	"github.com/PenHsuanWang/event-works/internal/application"
)

// Build identity metadata injected via -ldflags during container or release builds.
// Defaults remain safe development markers when built locally without flags.
var (
	BuildVersion = "dev"
	GitCommit    = "unknown"
	BuildTime    = "unknown"
)

// ErrInvalidCommand indicates an unknown or unsupported CLI command or argument.
var ErrInvalidCommand = errors.New("invalid command")

// WrapConfigError marks a configuration load error as ErrInvalidConfig so CLI
// exit classification maps it to the allowlisted INVALID_CONFIG error code.
func WrapConfigError(err error) error {
	if err == nil {
		return nil
	}
	return fmt.Errorf("%w: %v", application.ErrInvalidConfig, err)
}
