// Package schema implements EventWorks' local-only JSON Schema Draft 2020-12
// validation adapter, confining github.com/santhosh-tekuri/jsonschema/v6 inside
// this owning outbound adapter boundary.
//
// Cancellation note: ValidatePayload checks context cancellation cooperatively
// before decoding, before schema validation, and after schema validation. The
// underlying synchronous jsonschema.Schema.Validate call cannot be forcibly
// preempted; bounded payload size and nesting depth constrain evaluation work.
// Resource/performance note: Bounded JSON byte size and container nesting depth
// mitigate trivial parser/memory abuse, but do not constitute proof of a hard CPU
// or memory upper bound for arbitrary complex schemas or extreme-number operations
// (e.g., pathological regex/combinator or big-number evaluation). Complex-schema
// and extreme-number performance qualification belongs to PR07.
package schema

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/url"
	"slices"
	"strconv"
	"strings"

	"github.com/santhosh-tekuri/jsonschema/v6"

	"github.com/PenHsuanWang/event-works/internal/application"
)

const (
	localSchemaPrefix   = "urn:eventworks:schema:"
	draft202012URI      = "https://json-schema.org/draft/2020-12/schema"
	draft202012URIHash  = "https://json-schema.org/draft/2020-12/schema#"
	maxSanitizedPtrs    = 8
	maxSanitizedPtrLen  = 128
	maxSanitizedSummary = 256

	// Development default resource bounds for local schema compilation and direct payload validation.
	DefaultMaxSchemaResources = 64
	DefaultMaxSchemaBytes     = 262144
	DefaultMaxSchemaDepth     = 32
	DefaultMaxPayloadBytes    = 131072
	DefaultMaxPayloadDepth    = 32
)

// ValidatorOptions bounds trusted schema resource compilation and direct payload
// validation so direct adapter callers cannot bypass PR03 resource protections.
type ValidatorOptions struct {
	MaxSchemaResources int
	MaxSchemaBytes     int
	MaxSchemaDepth     int
	MaxPayloadBytes    int
	MaxPayloadDepth    int
}

// DefaultValidatorOptions returns the reviewed PR03 development resource bounds.
func DefaultValidatorOptions() ValidatorOptions {
	return ValidatorOptions{
		MaxSchemaResources: DefaultMaxSchemaResources,
		MaxSchemaBytes:     DefaultMaxSchemaBytes,
		MaxSchemaDepth:     DefaultMaxSchemaDepth,
		MaxPayloadBytes:    DefaultMaxPayloadBytes,
		MaxPayloadDepth:    DefaultMaxPayloadDepth,
	}
}

// Validate rejects non-positive or excessive resource bounds.
func (o ValidatorOptions) Validate() error {
	if o.MaxSchemaResources < 1 || o.MaxSchemaResources > 1024 {
		return fmt.Errorf("MaxSchemaResources must be between 1 and 1024")
	}
	if o.MaxSchemaBytes < 64 || o.MaxSchemaBytes > 4<<20 {
		return fmt.Errorf("MaxSchemaBytes must be between 64 and 4MiB")
	}
	if o.MaxSchemaDepth < 2 || o.MaxSchemaDepth > 128 {
		return fmt.Errorf("MaxSchemaDepth must be between 2 and 128")
	}
	if o.MaxPayloadBytes < 2 || o.MaxPayloadBytes > 10<<20 {
		return fmt.Errorf("MaxPayloadBytes must be between 2 and 10MiB")
	}
	if o.MaxPayloadDepth < 1 || o.MaxPayloadDepth > 128 {
		return fmt.Errorf("MaxPayloadDepth must be between 1 and 128")
	}
	return nil
}

// rejectAllURLLoader unconditionally blocks all external network, filesystem,
// or unregistered URI lookups during schema compilation so attacker-controlled
// or unapproved $ref/$dynamicRef targets can never be fetched.
type rejectAllURLLoader struct{}

func (rejectAllURLLoader) Load(url string) (any, error) {
	return nil, fmt.Errorf("external or unregistered schema reference %q is forbidden", url)
}

// Validator is an immutable, concurrency-safe implementation of application.SchemaValidator
// compiled solely from trusted locally registered Draft 2020-12 schema documents.
type Validator struct {
	schemas         map[string]*jsonschema.Schema
	maxPayloadBytes int
	maxPayloadDepth int
}

// NewValidator compiles trusted local Draft 2020-12 schemas using DefaultValidatorOptions.
func NewValidator(definitions map[string][]byte) (*Validator, error) {
	return NewValidatorWithOptions(definitions, DefaultValidatorOptions())
}

// NewValidatorWithOptions compiles the given named schema definitions into an immutable Validator.
// Every resource is validated against Draft 2020-12 dialect, local-only $id policy,
// strict UTF-8 JSON object syntax, and bounded size/depth. External $ref/$dynamicRef
// resolution is unconditionally disabled.
func NewValidatorWithOptions(definitions map[string][]byte, opts ValidatorOptions) (*Validator, error) {
	if err := opts.Validate(); err != nil {
		return nil, fmt.Errorf("invalid schema validator options: %w: %v", application.ErrInvalidConfig, err)
	}
	if len(definitions) == 0 {
		return nil, fmt.Errorf("schema definitions must not be empty: %w", application.ErrInvalidConfig)
	}
	if len(definitions) > opts.MaxSchemaResources {
		return nil, fmt.Errorf("schema resource count %d exceeds maximum %d: %w", len(definitions), opts.MaxSchemaResources, application.ErrInvalidConfig)
	}

	compiler := jsonschema.NewCompiler()
	compiler.DefaultDraft(jsonschema.Draft2020)
	compiler.UseLoader(rejectAllURLLoader{})

	ids := make([]string, 0, len(definitions))
	for id := range definitions {
		ids = append(ids, id)
	}
	slices.Sort(ids)

	docs := make(map[string]any, len(ids))
	for _, id := range ids {
		if !isValidSchemaID(id) {
			return nil, fmt.Errorf("invalid schema id %q: %w", id, application.ErrInvalidConfig)
		}
		raw := definitions[id]
		if len(raw) > opts.MaxSchemaBytes {
			return nil, fmt.Errorf("schema %q size %d exceeds maximum %d: %w", id, len(raw), opts.MaxSchemaBytes, application.ErrInvalidConfig)
		}
		if err := application.ValidateJSONObjectBounded(context.Background(), raw, opts.MaxSchemaDepth); err != nil {
			return nil, fmt.Errorf("schema %q invalid JSON object: %w", id, application.ErrInvalidConfig)
		}
		doc, err := jsonschema.UnmarshalJSON(bytes.NewReader(raw))
		if err != nil {
			return nil, fmt.Errorf("schema %q decode failed: %w", id, application.ErrInvalidConfig)
		}
		docs[id] = doc
		uri := localSchemaPrefix + id
		if err := compiler.AddResource(uri, doc); err != nil {
			return nil, fmt.Errorf("schema %q resource registration failed: %w", id, application.ErrInvalidConfig)
		}
	}

	// Enforce Draft 2020-12 dialect and local-resource policy across every root
	// schema, every embedded subschema keyword position, every embedded $id
	// resource, and every $ref/$dynamicRef JSON Pointer or anchor target (R02/F08).
	resources := make(map[string]resourceEntry, len(ids))
	for _, id := range ids {
		baseURI := localSchemaPrefix + id
		resources[baseURI] = resourceEntry{
			docID:   id,
			baseURI: baseURI,
			pointer: "",
			node:    docs[id],
		}
	}
	// Pre-index embedded local $id resources across standard schema positions so
	// forward references to embedded resources resolve deterministically.
	for _, id := range ids {
		if err := indexEmbeddedResources(id, "", docs[id], resources); err != nil {
			return nil, fmt.Errorf("schema %q policy violation: %w: %v", id, application.ErrInvalidConfig, err)
		}
	}
	for _, id := range ids {
		visited := make(map[string]struct{})
		rootRes := resources[localSchemaPrefix+id]
		if err := validateSubschemaPolicy(rootRes, "", docs[id], resources, visited); err != nil {
			return nil, fmt.Errorf("schema %q policy violation: %w: %v", id, application.ErrInvalidConfig, err)
		}
	}

	compiled := make(map[string]*jsonschema.Schema, len(ids))
	for _, id := range ids {
		s, err := compiler.Compile(localSchemaPrefix + id)
		if err != nil {
			return nil, fmt.Errorf("schema %q compile failed: %w", id, application.ErrInvalidConfig)
		}
		compiled[id] = s
	}

	return &Validator{
		schemas:         compiled,
		maxPayloadBytes: opts.MaxPayloadBytes,
		maxPayloadDepth: opts.MaxPayloadDepth,
	}, nil
}

var singleSubschemaKeywords = []string{
	"not", "if", "then", "else", "contains", "propertyNames",
	"additionalProperties", "items", "unevaluatedItems", "unevaluatedProperties",
	"contentSchema",
}

var arraySubschemaKeywords = []string{
	"allOf", "anyOf", "oneOf", "prefixItems",
}

var mapSubschemaKeywords = []string{
	"$defs", "definitions", "properties", "patternProperties", "dependentSchemas",
}

type resourceEntry struct {
	docID   string
	baseURI string
	pointer string
	node    any
}

func indexEmbeddedResources(docID, pointer string, node any, resources map[string]resourceEntry) error {
	obj, ok := node.(map[string]any)
	if !ok {
		return nil
	}
	if rawID, exists := obj["$id"]; exists {
		idURI, ok := rawID.(string)
		if !ok {
			return fmt.Errorf("$id must be a string")
		}
		if !strings.HasPrefix(idURI, localSchemaPrefix) || strings.Contains(idURI, "#") {
			return fmt.Errorf("non-local or fragmented schema $id %q is forbidden", idURI)
		}
		resources[idURI] = resourceEntry{
			docID:   docID,
			baseURI: idURI,
			pointer: pointer,
			node:    obj,
		}
	}
	for _, kw := range singleSubschemaKeywords {
		if child, exists := obj[kw]; exists {
			if err := indexEmbeddedResources(docID, pointer+"/"+escapeJSONPointer(kw), child, resources); err != nil {
				return err
			}
		}
	}
	for _, kw := range arraySubschemaKeywords {
		if rawArr, exists := obj[kw]; exists {
			if arr, ok := rawArr.([]any); ok {
				for i, elem := range arr {
					if err := indexEmbeddedResources(docID, pointer+"/"+escapeJSONPointer(kw)+"/"+strconv.Itoa(i), elem, resources); err != nil {
						return err
					}
				}
			}
		}
	}
	for _, kw := range mapSubschemaKeywords {
		if rawMap, exists := obj[kw]; exists {
			if subMap, ok := rawMap.(map[string]any); ok {
				for k, val := range subMap {
					if err := indexEmbeddedResources(docID, pointer+"/"+escapeJSONPointer(kw)+"/"+escapeJSONPointer(k), val, resources); err != nil {
						return err
					}
				}
			}
		}
	}
	return nil
}

// validateSubschemaPolicy enforces Draft 2020-12 dialect and local $id policy
// across the root schema, all Draft 2020-12 subschema positions, embedded $id
// resources, and any $ref / $dynamicRef JSON Pointer or anchor target (even
// under non-standard custom keys), while leaving ordinary business property names untouched.
func validateSubschemaPolicy(activeRes resourceEntry, pointer string, node any, resources map[string]resourceEntry, visited map[string]struct{}) error {
	visitKey := activeRes.baseURI + "#" + pointer
	if _, seen := visited[visitKey]; seen {
		return nil
	}
	visited[visitKey] = struct{}{}

	obj, ok := node.(map[string]any)
	if !ok {
		return nil
	}

	if rawDialect, exists := obj["$schema"]; exists {
		dialect, ok := rawDialect.(string)
		if !ok {
			return fmt.Errorf("$schema must be a string")
		}
		if dialect != draft202012URI && dialect != draft202012URIHash {
			return fmt.Errorf("unsupported schema dialect %q (only Draft 2020-12 is permitted)", dialect)
		}
	}
	if rawID, exists := obj["$id"]; exists {
		idURI, ok := rawID.(string)
		if !ok {
			return fmt.Errorf("$id must be a string")
		}
		if !strings.HasPrefix(idURI, localSchemaPrefix) || strings.Contains(idURI, "#") {
			return fmt.Errorf("non-local or fragmented schema $id %q is forbidden", idURI)
		}
		// F08: Embedded $id establishes a new active base URI for relative $ref resolution.
		activeRes = resourceEntry{
			docID:   activeRes.docID,
			baseURI: idURI,
			pointer: "",
			node:    obj,
		}
		resources[idURI] = activeRes
		pointer = ""
		visited[activeRes.baseURI+"#"] = struct{}{}
	}

	// Follow $ref and $dynamicRef targets fail-closed so every executable subschema
	// target is verified under the approved dialect and local-resource policy (R02/F08).
	for _, refKW := range []string{"$ref", "$dynamicRef"} {
		if rawRef, exists := obj[refKW]; exists {
			refStr, ok := rawRef.(string)
			if !ok {
				return fmt.Errorf("%s must be a string", refKW)
			}
			if err := validateRefTarget(activeRes, refKW, refStr, resources, visited); err != nil {
				return err
			}
		}
	}

	for _, kw := range singleSubschemaKeywords {
		if child, exists := obj[kw]; exists {
			if err := validateSubschemaPolicy(activeRes, pointer+"/"+escapeJSONPointer(kw), child, resources, visited); err != nil {
				return err
			}
		}
	}
	for _, kw := range arraySubschemaKeywords {
		if rawArr, exists := obj[kw]; exists {
			if arr, ok := rawArr.([]any); ok {
				for i, elem := range arr {
					childPtr := pointer + "/" + escapeJSONPointer(kw) + "/" + strconv.Itoa(i)
					if err := validateSubschemaPolicy(activeRes, childPtr, elem, resources, visited); err != nil {
						return err
					}
				}
			}
		}
	}
	for _, kw := range mapSubschemaKeywords {
		if rawMap, exists := obj[kw]; exists {
			// Inspect map VALUES (subschemas), never map KEYS (which under "properties"
			// are ordinary business-data field names that may legitimately be "$schema" or "$id").
			if subMap, ok := rawMap.(map[string]any); ok {
				for k, val := range subMap {
					childPtr := pointer + "/" + escapeJSONPointer(kw) + "/" + escapeJSONPointer(k)
					if err := validateSubschemaPolicy(activeRes, childPtr, val, resources, visited); err != nil {
						return err
					}
				}
			}
		}
	}
	if rawDeps, exists := obj["dependencies"]; exists {
		if depMap, ok := rawDeps.(map[string]any); ok {
			for k, val := range depMap {
				if _, isObj := val.(map[string]any); isObj {
					childPtr := pointer + "/dependencies/" + escapeJSONPointer(k)
					if err := validateSubschemaPolicy(activeRes, childPtr, val, resources, visited); err != nil {
						return err
					}
				}
			}
		}
	}
	return nil
}

func validateRefTarget(activeRes resourceEntry, refKW, ref string, resources map[string]resourceEntry, visited map[string]struct{}) error {
	basePart, rawFrag, hasFrag := strings.Cut(ref, "#")

	targetBaseURI := activeRes.baseURI
	if basePart != "" {
		baseURL, err := url.Parse(activeRes.baseURI)
		if err != nil {
			return fmt.Errorf("invalid active base URI %q: %w", activeRes.baseURI, err)
		}
		refURL, err := url.Parse(basePart)
		if err != nil {
			return fmt.Errorf("invalid reference URI %q: %w", ref, err)
		}
		resolvedBase := baseURL.ResolveReference(refURL).String()
		if !strings.HasPrefix(resolvedBase, localSchemaPrefix) {
			return fmt.Errorf("external or non-local reference %q is forbidden", ref)
		}
		targetBaseURI = resolvedBase
	}

	targetRes, exists := resources[targetBaseURI]
	if !exists {
		// F08: Fail closed — never silently approve an unresolvable reference target.
		return fmt.Errorf("unregistered local schema reference %q", ref)
	}
	if !hasFrag || rawFrag == "" {
		return validateSubschemaPolicy(targetRes, "", targetRes.node, resources, visited)
	}

	// F08: RFC 6901 §6 URI fragment percent-decoding BEFORE JSON Pointer / anchor dispatch.
	frag, err := url.PathUnescape(rawFrag)
	if err != nil {
		return fmt.Errorf("malformed percent-encoding in reference %q: %w", ref, err)
	}
	if strings.HasPrefix(frag, "/") {
		resolved, ok := resolveJSONPointer(targetRes.node, frag)
		if !ok {
			return fmt.Errorf("unresolvable JSON Pointer %q in reference %q", frag, ref)
		}
		return validateSubschemaPolicy(targetRes, frag, resolved, resources, visited)
	}

	// Plain anchor (#anchor or $dynamicAnchor): fail closed if no matching anchor exists.
	matched, err := validateMatchingAnchors(targetRes, "", targetRes.node, frag, resources, visited)
	if err != nil {
		return err
	}
	if refKW == "$dynamicRef" {
		// $dynamicRef may resolve to a matching $dynamicAnchor in any registered local resource.
		for _, res := range resources {
			if res.baseURI == targetRes.baseURI {
				continue
			}
			m, err := validateMatchingAnchors(res, "", res.node, frag, resources, visited)
			if err != nil {
				return err
			}
			matched += m
		}
	}
	if matched == 0 {
		return fmt.Errorf("unresolvable anchor %q in reference %q", frag, ref)
	}
	return nil
}

// resolveJSONPointer evaluates a decoded RFC 6901 JSON Pointer strictly:
//   - "" resolves to root itself
//   - "/" resolves to property "" (empty-string key) of the root object (F08)
func resolveJSONPointer(root any, pointer string) (any, bool) {
	if pointer == "" {
		return root, true
	}
	if !strings.HasPrefix(pointer, "/") {
		return nil, false
	}
	curr := root
	parts := strings.Split(pointer[1:], "/")
	for _, rawPart := range parts {
		seg := strings.ReplaceAll(strings.ReplaceAll(rawPart, "~1", "/"), "~0", "~")
		switch typed := curr.(type) {
		case map[string]any:
			next, ok := typed[seg]
			if !ok {
				return nil, false
			}
			curr = next
		case []any:
			idx, err := strconv.Atoi(seg)
			if err != nil || idx < 0 || idx >= len(typed) {
				return nil, false
			}
			curr = typed[idx]
		default:
			return nil, false
		}
	}
	return curr, true
}

func validateMatchingAnchors(res resourceEntry, pointer string, node any, anchor string, resources map[string]resourceEntry, visited map[string]struct{}) (int, error) {
	count := 0
	switch typed := node.(type) {
	case map[string]any:
		if a, ok := typed["$anchor"].(string); ok && a == anchor {
			count++
			if err := validateSubschemaPolicy(res, pointer, typed, resources, visited); err != nil {
				return count, err
			}
		}
		if da, ok := typed["$dynamicAnchor"].(string); ok && da == anchor {
			count++
			if err := validateSubschemaPolicy(res, pointer, typed, resources, visited); err != nil {
				return count, err
			}
		}
		for k, v := range typed {
			m, err := validateMatchingAnchors(res, pointer+"/"+escapeJSONPointer(k), v, anchor, resources, visited)
			count += m
			if err != nil {
				return count, err
			}
		}
	case []any:
		for i, elem := range typed {
			m, err := validateMatchingAnchors(res, pointer+"/"+strconv.Itoa(i), elem, anchor, resources, visited)
			count += m
			if err != nil {
				return count, err
			}
		}
	}
	return count, nil
}

func escapeJSONPointer(seg string) string {
	return strings.ReplaceAll(strings.ReplaceAll(seg, "~", "~0"), "/", "~1")
}

// ValidatePayload validates a bounded JSON object payload against the compiled local
// schema identified by schemaID. Numeric precision is preserved via json.Number decoding,
// and validation errors report only bounded safe JSON pointers (never raw payload values).
func (v *Validator) ValidatePayload(ctx context.Context, schemaID string, payload json.RawMessage) error {
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return err
		}
	}
	if v == nil {
		return fmt.Errorf("nil schema validator: %w", application.ErrInvalidConfig)
	}
	compiled, ok := v.schemas[schemaID]
	if !ok {
		return fmt.Errorf("unknown schema %q: %w", schemaID, application.ErrInvalidConfig)
	}
	if len(payload) > v.maxPayloadBytes {
		return fmt.Errorf("payload size %d exceeds maximum %d: %w", len(payload), v.maxPayloadBytes, application.ErrPayloadTooLarge)
	}
	if err := application.ValidateJSONObjectBounded(ctx, payload, v.maxPayloadDepth); err != nil {
		return err
	}

	// jsonschema.UnmarshalJSON uses json.Decoder.UseNumber internally, preserving
	// exact JSON numeric fidelity (e.g., 9007199254740993) without float64 rounding.
	instance, err := jsonschema.UnmarshalJSON(bytes.NewReader(payload))
	if err != nil {
		return fmt.Errorf("decode payload for schema validation: %w", application.ErrInvalidInput)
	}
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return err
		}
	}

	valErr := compiled.Validate(instance)
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return err
		}
	}
	if valErr != nil {
		return sanitizeValidationError(schemaID, valErr)
	}
	return nil
}

func sanitizeValidationError(schemaID string, err error) error {
	var ve *jsonschema.ValidationError
	if !errors.As(err, &ve) {
		return &application.SchemaValidationError{
			SchemaID: schemaID,
			Summary:  "payload failed schema validation",
		}
	}

	pointers := collectSafePointers(ve)
	summary := "payload does not satisfy configured schema"
	if len(summary) > maxSanitizedSummary {
		summary = summary[:maxSanitizedSummary]
	}
	return &application.SchemaValidationError{
		SchemaID: schemaID,
		Pointers: pointers,
		Summary:  summary,
	}
}

func collectSafePointers(root *jsonschema.ValidationError) []string {
	var ptrs []string
	seen := make(map[string]struct{})
	var walk func(e *jsonschema.ValidationError)
	walk = func(e *jsonschema.ValidationError) {
		if e == nil || len(ptrs) >= maxSanitizedPtrs {
			return
		}
		if len(e.Causes) == 0 {
			ptr := formatJSONPointer(e.InstanceLocation)
			if _, dup := seen[ptr]; !dup {
				seen[ptr] = struct{}{}
				ptrs = append(ptrs, ptr)
			}
			return
		}
		for _, child := range e.Causes {
			walk(child)
			if len(ptrs) >= maxSanitizedPtrs {
				return
			}
		}
	}
	walk(root)
	slices.Sort(ptrs)
	return ptrs
}

func formatJSONPointer(loc []string) string {
	if len(loc) == 0 {
		return "/"
	}
	var b strings.Builder
	for _, seg := range loc {
		b.WriteByte('/')
		for i := 0; i < len(seg); i++ {
			c := seg[i]
			if c == '~' {
				b.WriteString("~0")
			} else if c == '/' {
				b.WriteString("~1")
			} else if c >= 0x20 && c <= 0x7e {
				b.WriteByte(c)
			} else {
				b.WriteByte('?')
			}
		}
	}
	out := b.String()
	if len(out) > maxSanitizedPtrLen {
		return out[:maxSanitizedPtrLen]
	}
	return out
}

func isValidSchemaID(id string) bool {
	if len(id) == 0 || len(id) > 128 {
		return false
	}
	for i := 0; i < len(id); i++ {
		c := id[i]
		isAlpha := (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z')
		isDigit := c >= '0' && c <= '9'
		isAllowed := c == '.' || c == '_' || c == '-'
		if !isAlpha && !isDigit && !isAllowed {
			return false
		}
	}
	return true
}
