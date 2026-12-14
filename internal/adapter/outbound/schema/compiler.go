package schema

import "github.com/PenHsuanWang/event-works/internal/application"

// Compiler adapts the Draft 2020-12 JSON Schema adapter to application.SchemaCompiler
// so execution services can compile pinned historical pipeline schemas without
// importing concrete schema libraries.
type Compiler struct {
	Options ValidatorOptions
}

// NewCompiler constructs a SchemaCompiler using the provided ValidatorOptions
// (or DefaultValidatorOptions when zero-valued).
func NewCompiler(opts ValidatorOptions) *Compiler {
	if opts == (ValidatorOptions{}) {
		opts = DefaultValidatorOptions()
	}
	return &Compiler{Options: opts}
}

// Compile compiles a bounded map of trusted local Draft 2020-12 schema documents.
func (c *Compiler) Compile(schemas map[string][]byte) (application.SchemaValidator, error) {
	opts := DefaultValidatorOptions()
	if c != nil && c.Options != (ValidatorOptions{}) {
		opts = c.Options
	}
	return NewValidatorWithOptions(schemas, opts)
}
