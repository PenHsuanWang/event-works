package application

import (
	"cmp"
	"fmt"
	"reflect"
	"slices"

	"github.com/PenHsuanWang/event-works/internal/domain"
)

// ProcessorRegistration binds an exact (ProcessorID, ProcessorVersion) key to
// a trusted compiled Processor implementation during bootstrap composition.
type ProcessorRegistration struct {
	Key       domain.ProcessorKey
	Processor Processor
}

// ProcessorRegistry is an immutable, concurrency-safe exact-version registry
// of compiled processors. Once constructed, its contents cannot be mutated.
type ProcessorRegistry struct {
	processors map[domain.ProcessorKey]Processor
	keys       []domain.ProcessorKey
}

// NewProcessorRegistry validates registrations and freezes an immutable registry.
// Caller mutations to the registrations slice after construction have no effect.
func NewProcessorRegistry(registrations []ProcessorRegistration) (*ProcessorRegistry, error) {
	entries := make(map[domain.ProcessorKey]Processor, len(registrations))
	keys := make([]domain.ProcessorKey, 0, len(registrations))

	for i, reg := range registrations {
		if err := reg.Key.Validate(); err != nil {
			return nil, fmt.Errorf("registration[%d]: %w: %v", i, ErrInvalidRegistration, err)
		}
		if isNilProcessor(reg.Processor) {
			return nil, fmt.Errorf("registration[%d] (%s): nil processor: %w", i, reg.Key, ErrInvalidRegistration)
		}
		if _, exists := entries[reg.Key]; exists {
			return nil, fmt.Errorf("registration[%d] (%s): %w", i, reg.Key, ErrDuplicateProcessor)
		}
		entries[reg.Key] = reg.Processor
		keys = append(keys, reg.Key)
	}

	slices.SortFunc(keys, func(a, b domain.ProcessorKey) int {
		if c := cmp.Compare(a.ID(), b.ID()); c != 0 {
			return c
		}
		return cmp.Compare(a.Version(), b.Version())
	})

	return &ProcessorRegistry{
		processors: entries,
		keys:       keys,
	}, nil
}

// Resolve returns the compiled processor registered for the exact (id, version) key.
// It never falls back to a newer or different version.
func (r *ProcessorRegistry) Resolve(key domain.ProcessorKey) (Processor, error) {
	if err := key.Validate(); err != nil {
		return nil, fmt.Errorf("%w: %v", ErrInvalidInput, err)
	}
	if r == nil {
		return nil, fmt.Errorf("%s: %w", key, ErrUnsupportedProcessor)
	}
	p, ok := r.processors[key]
	if !ok {
		return nil, fmt.Errorf("%s: %w", key, ErrUnsupportedProcessor)
	}
	return p, nil
}

// SupportedKeys returns a sorted defensive copy of all registered processor keys.
func (r *ProcessorRegistry) SupportedKeys() []domain.ProcessorKey {
	if r == nil {
		return nil
	}
	return slices.Clone(r.keys)
}

// Len returns the number of registered processors.
func (r *ProcessorRegistry) Len() int {
	if r == nil {
		return 0
	}
	return len(r.processors)
}

// isNilProcessor reports whether p is nil or a typed-nil interface value.
func isNilProcessor(p Processor) bool {
	if p == nil {
		return true
	}
	v := reflect.ValueOf(p)
	switch v.Kind() {
	case reflect.Chan, reflect.Func, reflect.Interface, reflect.Map, reflect.Pointer, reflect.Slice:
		return v.IsNil()
	default:
		return false
	}
}
