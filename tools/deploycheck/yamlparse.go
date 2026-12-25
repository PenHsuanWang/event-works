package main

import (
	"fmt"
	"strconv"
	"strings"
)

// Supported rendered-artifact YAML input contract (F06-C):
//
// parseYAMLDocuments parses the bounded subset of YAML emitted by `kubectl kustomize`
// for EventWorks Kubernetes manifests using pure Go stdlib (NOT a general-purpose
// YAML 1.2 parser).
//
// Supported constructs:
//   - Multi-document streams separated by `---` (and optional `...` end marker)
//   - Space-indented block mappings (`key: value`, `key:\n  ...`)
//   - Space-indented block sequences (`- item`, `- key: val`)
//   - Literal block scalars (`|` and `|-`) for embedded ConfigMap JSON/schema files
//   - Single- and double-quoted strings, plain strings, base-10 integers, booleans
//     (`true`/`false`), `null`/`~`, empty `[]`/`{}`, and flat scalar flow sequences (`[a, b]`)
//   - `#` comments
//
// Explicitly rejected constructs (fail closed rather than silently misinterpreting):
//   - Duplicate mapping keys (at any nesting depth, including sequence mapping items)
//   - Leading tab indentation
//   - YAML anchors (`&name`), aliases (`*name`), and merge keys (`<<`)
//   - Explicit YAML tags (`!tag`, `!!type`)
//   - Folded/other block scalar chomping forms (`>`, `>-`, `>+`, `|+`)
//   - Non-empty flow mappings (`{k: v}`) or nested flow collections (`[[...]]`, `[{...}]`)
//   - Unclosed single- or double-quoted scalars
//   - Non-mapping root documents
func parseYAMLDocuments(raw string) ([]map[string]any, error) {
	chunks := splitYAMLDocumentChunks(raw)
	var docs []map[string]any
	for idx, chunk := range chunks {
		lines, err := tokenizeYAMLLines(chunk)
		if err != nil {
			return nil, fmt.Errorf("yaml doc[%d]: %w", idx, err)
		}
		if len(lines) == 0 {
			continue
		}
		val, nextIdx, err := parseYAMLNode(lines, 0, lines[0].indent)
		if err != nil {
			return nil, fmt.Errorf("yaml doc[%d]: %w", idx, err)
		}
		if nextIdx != len(lines) {
			return nil, fmt.Errorf("yaml doc[%d]: unexpected trailing content at line %d", idx, lines[nextIdx].lineNo)
		}
		m, ok := val.(map[string]any)
		if !ok {
			return nil, fmt.Errorf("yaml doc[%d]: root must be a mapping", idx)
		}
		docs = append(docs, m)
	}
	return docs, nil
}

type yamlLine struct {
	indent int
	text   string
	raw    string
	lineNo int
}

func splitYAMLDocumentChunks(raw string) []string {
	var chunks []string
	var cur []string
	for _, line := range strings.Split(strings.ReplaceAll(raw, "\r\n", "\n"), "\n") {
		tr := strings.TrimSpace(line)
		if tr == "---" || tr == "..." {
			if len(cur) > 0 {
				chunks = append(chunks, strings.Join(cur, "\n"))
				cur = nil
			}
			continue
		}
		cur = append(cur, line)
	}
	if len(cur) > 0 {
		chunks = append(chunks, strings.Join(cur, "\n"))
	}
	return chunks
}

func tokenizeYAMLLines(chunk string) ([]yamlLine, error) {
	rawLines := strings.Split(chunk, "\n")
	var out []yamlLine
	for i := 0; i < len(rawLines); i++ {
		raw := rawLines[i]
		trimmed := strings.TrimSpace(raw)
		if trimmed == "" || strings.HasPrefix(trimmed, "#") {
			continue
		}
		// Reject leading tab indentation (forbidden in YAML).
		for p := 0; p < len(raw); p++ {
			if raw[p] == ' ' {
				continue
			}
			if raw[p] == '\t' {
				return nil, fmt.Errorf("line %d: tab indentation is unsupported in rendered YAML", i+1)
			}
			break
		}
		indent := countLeadingSpaces(raw)
		cleaned := stripInlineYAMLComment(strings.TrimLeft(raw, " "))
		cleaned = strings.TrimRight(cleaned, " \t")
		if strings.TrimSpace(cleaned) == "" {
			continue
		}
		if strings.HasPrefix(cleaned, "%") {
			return nil, fmt.Errorf("line %d: YAML directives (%q) are unsupported", i+1, cleaned)
		}

		// Detect block scalar markers (support `|` and `|-`; reject unsupported `>`, `>+`, `>-`, `|+`).
		if key, valPart, isKV := splitYAMLKV(cleaned); isKV {
			if valPart == "|" || valPart == "|-" {
				blockIndent := -1
				var blockLines []string
				j := i + 1
				for ; j < len(rawLines); j++ {
					bl := rawLines[j]
					if strings.TrimSpace(bl) == "" {
						blockLines = append(blockLines, "")
						continue
					}
					bi := countLeadingSpaces(bl)
					if bi <= indent {
						break
					}
					if blockIndent == -1 {
						blockIndent = bi
					}
					if len(bl) >= blockIndent {
						blockLines = append(blockLines, bl[blockIndent:])
					} else {
						blockLines = append(blockLines, strings.TrimLeft(bl, " "))
					}
				}
				content := strings.TrimRight(strings.Join(blockLines, "\n"), "\n")
				out = append(out, yamlLine{
					indent: indent,
					text:   strconv.Quote(key) + ": " + strconv.Quote(content),
					raw:    raw,
					lineNo: i + 1,
				})
				i = j - 1
				continue
			}
			if valPart == ">" || valPart == ">-" || valPart == ">+" || valPart == "|+" ||
				strings.HasPrefix(valPart, "|") || strings.HasPrefix(valPart, ">") {
				return nil, fmt.Errorf("line %d: unsupported block scalar indicator %q (only `|` and `|-` are supported)", i+1, valPart)
			}
		}

		out = append(out, yamlLine{
			indent: indent,
			text:   cleaned,
			raw:    raw,
			lineNo: i + 1,
		})
	}
	return out, nil
}

func countLeadingSpaces(s string) int {
	n := 0
	for n < len(s) && s[n] == ' ' {
		n++
	}
	return n
}

func stripInlineYAMLComment(s string) string {
	inSingle := false
	inDouble := false
	escaped := false
	for i := 0; i < len(s); i++ {
		c := s[i]
		if escaped {
			escaped = false
			continue
		}
		if inDouble && c == '\\' {
			escaped = true
			continue
		}
		if c == '\'' && !inDouble {
			inSingle = !inSingle
			continue
		}
		if c == '"' && !inSingle {
			inDouble = !inDouble
			continue
		}
		if c == '#' && !inSingle && !inDouble {
			if i == 0 || s[i-1] == ' ' || s[i-1] == '\t' {
				return s[:i]
			}
		}
	}
	return s
}

func parseYAMLNode(lines []yamlLine, idx, minIndent int) (any, int, error) {
	if idx >= len(lines) {
		return nil, idx, fmt.Errorf("unexpected EOF")
	}
	if strings.HasPrefix(lines[idx].text, "- ") || lines[idx].text == "-" {
		return parseYAMLSeq(lines, idx, lines[idx].indent)
	}
	return parseYAMLMap(lines, idx, lines[idx].indent)
}

func parseYAMLSeq(lines []yamlLine, idx, seqIndent int) ([]any, int, error) {
	var out []any
	for idx < len(lines) {
		l := lines[idx]
		if l.indent < seqIndent {
			break
		}
		if l.indent != seqIndent || (!strings.HasPrefix(l.text, "- ") && l.text != "-") {
			break
		}
		rest := strings.TrimSpace(strings.TrimPrefix(l.text, "-"))
		if rest == "" {
			idx++
			if idx < len(lines) && lines[idx].indent > seqIndent {
				val, nextIdx, err := parseYAMLNode(lines, idx, lines[idx].indent)
				if err != nil {
					return nil, idx, err
				}
				out = append(out, val)
				idx = nextIdx
			} else {
				out = append(out, nil)
			}
			continue
		}
		// Inline mapping item starting on same line as "- key: val"
		if key, valPart, isKV := splitYAMLKV(rest); isKV {
			if err := validateYAMLKey(key, l.lineNo); err != nil {
				return nil, idx, err
			}
			itemIndent := seqIndent + 2
			m := make(map[string]any)
			idx++
			if valPart != "" {
				sv, err := parseYAMLScalar(valPart, l.lineNo)
				if err != nil {
					return nil, idx, err
				}
				m[key] = sv
			} else if idx < len(lines) && lines[idx].indent > itemIndent {
				sub, nextIdx, err := parseYAMLNode(lines, idx, lines[idx].indent)
				if err != nil {
					return nil, idx, err
				}
				m[key] = sub
				idx = nextIdx
			} else if idx < len(lines) && lines[idx].indent == itemIndent && (strings.HasPrefix(lines[idx].text, "- ") || lines[idx].text == "-") {
				sub, nextIdx, err := parseYAMLSeq(lines, idx, itemIndent)
				if err != nil {
					return nil, idx, err
				}
				m[key] = sub
				idx = nextIdx
			} else {
				m[key] = nil
			}
			// Consume sibling map keys indented at itemIndent, rejecting duplicates!
			if idx < len(lines) && lines[idx].indent == itemIndent && !strings.HasPrefix(lines[idx].text, "- ") && lines[idx].text != "-" {
				more, nextIdx, err := parseYAMLMap(lines, idx, itemIndent)
				if err != nil {
					return nil, idx, err
				}
				for k, v := range more {
					if _, dup := m[k]; dup {
						return nil, idx, fmt.Errorf("line %d: duplicate mapping key %q in sequence item", l.lineNo, k)
					}
					m[k] = v
				}
				idx = nextIdx
			}
			out = append(out, m)
			continue
		}
		sv, err := parseYAMLScalar(rest, l.lineNo)
		if err != nil {
			return nil, idx, err
		}
		out = append(out, sv)
		idx++
	}
	return out, idx, nil
}

func parseYAMLMap(lines []yamlLine, idx, mapIndent int) (map[string]any, int, error) {
	out := make(map[string]any)
	for idx < len(lines) {
		l := lines[idx]
		if l.indent < mapIndent {
			break
		}
		if l.indent != mapIndent {
			return nil, idx, fmt.Errorf("line %d: unexpected indent %d (expected %d)", l.lineNo, l.indent, mapIndent)
		}
		if strings.HasPrefix(l.text, "- ") || l.text == "-" {
			break
		}
		key, valPart, ok := splitYAMLKV(l.text)
		if !ok {
			return nil, idx, fmt.Errorf("line %d: expected key: value, got %q", l.lineNo, l.text)
		}
		if err := validateYAMLKey(key, l.lineNo); err != nil {
			return nil, idx, err
		}
		if _, dup := out[key]; dup {
			return nil, idx, fmt.Errorf("line %d: duplicate mapping key %q", l.lineNo, key)
		}
		idx++
		if valPart != "" {
			sv, err := parseYAMLScalar(valPart, l.lineNo)
			if err != nil {
				return nil, idx, err
			}
			out[key] = sv
			continue
		}
		if idx < len(lines) && lines[idx].indent > mapIndent {
			sub, nextIdx, err := parseYAMLNode(lines, idx, lines[idx].indent)
			if err != nil {
				return nil, idx, err
			}
			out[key] = sub
			idx = nextIdx
			continue
		}
		// Kustomize emits sequence items at the same indent as the parent key ("ports:\n- port: 80").
		if idx < len(lines) && lines[idx].indent == mapIndent && (strings.HasPrefix(lines[idx].text, "- ") || lines[idx].text == "-") {
			sub, nextIdx, err := parseYAMLSeq(lines, idx, mapIndent)
			if err != nil {
				return nil, idx, err
			}
			out[key] = sub
			idx = nextIdx
			continue
		}
		out[key] = nil
	}
	return out, idx, nil
}

func validateYAMLKey(key string, lineNo int) error {
	if key == "<<" {
		return fmt.Errorf("line %d: YAML merge key '<<' is unsupported", lineNo)
	}
	if strings.HasPrefix(key, "&") || strings.HasPrefix(key, "*") || strings.HasPrefix(key, "!") {
		return fmt.Errorf("line %d: unsupported YAML anchor/alias/tag key %q", lineNo, key)
	}
	if strings.HasPrefix(key, "{") || strings.HasPrefix(key, "[") || strings.HasPrefix(key, "?") {
		return fmt.Errorf("line %d: unsupported complex YAML key %q", lineNo, key)
	}
	return nil
}

func splitYAMLKV(s string) (string, string, bool) {
	inSingle := false
	inDouble := false
	escaped := false
	for i := 0; i < len(s); i++ {
		c := s[i]
		if escaped {
			escaped = false
			continue
		}
		if inDouble && c == '\\' {
			escaped = true
			continue
		}
		if c == '\'' && !inDouble {
			inSingle = !inSingle
			continue
		}
		if c == '"' && !inSingle {
			inDouble = !inDouble
			continue
		}
		if c == ':' && !inSingle && !inDouble {
			if i+1 == len(s) || s[i+1] == ' ' || s[i+1] == '\t' {
				rawK := strings.TrimSpace(s[:i])
				if rawK == "" {
					return "", "", false
				}
				k := rawK
				if len(rawK) >= 2 && rawK[0] == '"' && rawK[len(rawK)-1] == '"' {
					if unq, err := strconv.Unquote(rawK); err == nil {
						k = unq
					} else {
						return "", "", false
					}
				} else if len(rawK) >= 2 && rawK[0] == '\'' && rawK[len(rawK)-1] == '\'' {
					k = strings.ReplaceAll(rawK[1:len(rawK)-1], "''", "'")
				}
				v := strings.TrimSpace(s[i+1:])
				return k, v, k != ""
			}
		}
	}
	return "", "", false
}

func parseYAMLScalar(raw string, lineNo int) (any, error) {
	s := strings.TrimSpace(raw)
	if s == "[]" {
		return []any{}, nil
	}
	if s == "{}" {
		return map[string]any{}, nil
	}
	if s == "null" || s == "~" {
		return nil, nil
	}
	if s == "true" {
		return true, nil
	}
	if s == "false" {
		return false, nil
	}
	// Quoted strings (must be cleanly closed).
	if strings.HasPrefix(s, "\"") {
		if len(s) < 2 || !strings.HasSuffix(s, "\"") {
			return nil, fmt.Errorf("line %d: unclosed double-quoted scalar", lineNo)
		}
		unq, err := strconv.Unquote(s)
		if err != nil {
			return nil, fmt.Errorf("line %d: invalid double-quoted scalar: %w", lineNo, err)
		}
		return unq, nil
	}
	if strings.HasPrefix(s, "'") {
		if len(s) < 2 || !strings.HasSuffix(s, "'") {
			return nil, fmt.Errorf("line %d: unclosed single-quoted scalar", lineNo)
		}
		return strings.ReplaceAll(s[1:len(s)-1], "''", "'"), nil
	}
	// Reject unsupported YAML anchors, aliases, tags, and non-empty flow mappings.
	if strings.HasPrefix(s, "&") || strings.HasPrefix(s, "*") || strings.HasPrefix(s, "!") {
		return nil, fmt.Errorf("line %d: unsupported YAML anchor/alias/tag syntax %q", lineNo, s)
	}
	if strings.HasPrefix(s, "{") {
		return nil, fmt.Errorf("line %d: unsupported non-empty YAML flow mapping %q", lineNo, s)
	}
	if strings.HasPrefix(s, "[") {
		if !strings.HasSuffix(s, "]") {
			return nil, fmt.Errorf("line %d: unclosed YAML flow sequence %q", lineNo, s)
		}
		inner := strings.TrimSpace(s[1 : len(s)-1])
		if inner == "" {
			return []any{}, nil
		}
		if strings.ContainsAny(inner, "[]{}") {
			return nil, fmt.Errorf("line %d: unsupported nested YAML flow collection %q", lineNo, s)
		}
		parts := strings.Split(inner, ",")
		out := make([]any, 0, len(parts))
		for _, p := range parts {
			sv, err := parseYAMLScalar(p, lineNo)
			if err != nil {
				return nil, err
			}
			out = append(out, sv)
		}
		return out, nil
	}
	if iv, err := strconv.ParseInt(s, 10, 64); err == nil {
		return iv, nil
	}
	return s, nil
}
