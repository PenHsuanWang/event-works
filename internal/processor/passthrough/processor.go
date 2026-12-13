// Package passthrough implements the EventWorks reference pass-through processor.
// It validates the JSON object payload and returns an independently owned copy
// preserving exact numeric semantics and raw bytes, with no external I/O.
package passthrough

import (
	"context"

	"github.com/PenHsuanWang/event-works/internal/application"
	"github.com/PenHsuanWang/event-works/internal/domain"
)

const (
	// DefaultID is the canonical processor identifier for the reference pass-through processor.
	DefaultID domain.ProcessorID = "passthrough"
	// DefaultVersion is the canonical version for the reference pass-through processor.
	DefaultVersion domain.ProcessorVersion = "1.0.0"
)

// Key returns the validated canonical ProcessorKey for this reference processor.
func Key() domain.ProcessorKey {
	key, err := domain.NewProcessorKey(DefaultID, DefaultVersion)
	if err != nil {
		panic(err)
	}
	return key
}

// Processor is a stateless, concurrency-safe pass-through implementation of application.Processor.
type Processor struct{}

// New constructs a new pass-through Processor.
func New() *Processor {
	return &Processor{}
}

// Process validates the input JSON object payload and returns an independently owned copy.
func (p *Processor) Process(ctx context.Context, input application.ProcessInput) (application.ProcessResult, error) {
	if err := ctx.Err(); err != nil {
		return application.ProcessResult{}, err
	}
	payload := input.Payload()
	if err := application.ValidateJSONObject(ctx, payload); err != nil {
		return application.ProcessResult{}, err
	}
	if err := ctx.Err(); err != nil {
		return application.ProcessResult{}, err
	}
	return application.NewProcessResultContext(ctx, payload, nil)
}
