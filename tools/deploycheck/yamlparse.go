package main

import (
	"fmt"
	"strconv"
	"strings"
)

// parseYAMLDocuments parses a multi-document Kubernetes/Kustomize YAML stream
// into structured map[string]any documents using pure Go stdlib.
// Supports block mappings, block sequences, block literal scalars (|), quoted
// strings, booleans, integers, empty []/{} collections, and # comments.
func parseYAMLDocuments(raw string) ([]map[string]any, error) {
	chunks := splitYAMLDocumentChunks(raw)
	var docs []map[string]any
	for idx, chunk := range chunks {
		lines := tokenizeYAMLLines(chunk)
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
		if strings.TrimSpace(line) == "---" {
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

func tokenizeYAMLLines(chunk string) []yamlLine {
	rawLines := strings.Split(chunk, "\n")
	var out []yamlLine
	for i := 0; i < len(rawLines); i++ {
		raw := rawLines[i]
		trimmed := strings.TrimSpace(raw)
		if trimmed == "" || strings.HasPrefix(trimmed, "#") {
			continue
		}
		indent := countLeadingSpaces(raw)
		cleaned := stripInlineYAMLComment(strings.TrimLeft(raw, " "))
		if strings.TrimSpace(cleaned) == "" {
			continue
		}
		out = append(out, yamlLine{
			indent: indent,
			text:   strings.TrimRight(cleaned, " "),
			raw:    raw,
			lineNo: i + 1,
		})
		// Preserve literal block scalar lines verbatim inside a synthetic raw payload
		// by keeping the remaining rawLines accessible via parseBlockScalar if needed.
		if strings.HasSuffix(strings.TrimSpace(cleaned), ": |") || strings.HasSuffix(strings.TrimSpace(cleaned), ": |-") {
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
			// Replace marker with an encoded scalar value so parseYAMLNode consumes it cleanly.
			keyPart, _, _ := strings.Cut(out[len(out)-1].text, ":")
			out[len(out)-1].text = keyPart + ": " + strconv.Quote(strings.TrimRight(strings.Join(blockLines, "\n"), "\n"))
			i = j - 1
		}
	}
	return out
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
			itemIndent := seqIndent + 2
			m := make(map[string]any)
			idx++
			if valPart != "" {
				m[key] = parseYAMLScalar(valPart)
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
			// Consume sibling map keys indented at itemIndent.
			if idx < len(lines) && lines[idx].indent == itemIndent && !strings.HasPrefix(lines[idx].text, "- ") && lines[idx].text != "-" {
				more, nextIdx, err := parseYAMLMap(lines, idx, itemIndent)
				if err != nil {
					return nil, idx, err
				}
				for k, v := range more {
					m[k] = v
				}
				idx = nextIdx
			}
			out = append(out, m)
			continue
		}
		out = append(out, parseYAMLScalar(rest))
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
		idx++
		if valPart != "" {
			out[key] = parseYAMLScalar(valPart)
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
				k := strings.TrimSpace(s[:i])
				if len(k) >= 2 && ((k[0] == '"' && k[len(k)-1] == '"') || (k[0] == '\'' && k[len(k)-1] == '\'')) {
					k = k[1 : len(k)-1]
				}
				v := strings.TrimSpace(s[i+1:])
				return k, v, k != ""
			}
		}
	}
	return "", "", false
}

func parseYAMLScalar(raw string) any {
	s := strings.TrimSpace(raw)
	if s == "[]" {
		return []any{}
	}
	if s == "{}" {
		return map[string]any{}
	}
	if s == "null" || s == "~" {
		return nil
	}
	if s == "true" {
		return true
	}
	if s == "false" {
		return false
	}
	if len(s) >= 2 && s[0] == '"' && s[len(s)-1] == '"' {
		if unq, err := strconv.Unquote(s); err == nil {
			return unq
		}
		return s[1 : len(s)-1]
	}
	if len(s) >= 2 && s[0] == '\'' && s[len(s)-1] == '\'' {
		return strings.ReplaceAll(s[1:len(s)-1], "''", "'")
	}
	if strings.HasPrefix(s, "[") && strings.HasSuffix(s, "]") {
		inner := strings.TrimSpace(s[1 : len(s)-1])
		if inner == "" {
			return []any{}
		}
		parts := strings.Split(inner, ",")
		out := make([]any, 0, len(parts))
		for _, p := range parts {
			out = append(out, parseYAMLScalar(p))
		}
		return out
	}
	if iv, err := strconv.ParseInt(s, 10, 64); err == nil {
		return iv
	}
	return s
}
