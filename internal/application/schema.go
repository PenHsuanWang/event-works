package application

import (
	"context"
	"encoding/json"
)

// SchemaValidator is the consumer-owned port for validating a business JSON object
// payload against a locally compiled, trusted pipeline JSON Schema (Draft 2020-12).
// Concrete schema-library types remain confined to the owning outbound adapter.
type SchemaValidator interface {
	ValidatePayload(ctx context.Context, schemaID string, payload json.RawMessage) error
}
