package config

import (
	"bytes"
	"encoding/json"
	"fmt"
	"strings"
)

// AuditItem mirrors Python tellapart.aurproxy.audit.AuditItem.
type AuditItem struct {
	Name  string
	Value any
}

// Render serializes the AuditItem tree into JSON formatted identically to Python json.dumps.
func (a AuditItem) Render() string {
	return formatAuditValue(a)
}

func marshalNoEscape(v any) string {
	var buf bytes.Buffer
	enc := json.NewEncoder(&buf)
	enc.SetEscapeHTML(false)
	if err := enc.Encode(v); err != nil {
		return "null"
	}
	return strings.TrimSuffix(buf.String(), "\n")
}

func formatAuditValue(v any) string {
	switch x := v.(type) {
	case AuditItem:
		return fmt.Sprintf("{%s: %s}", marshalNoEscape(x.Name), formatAuditValue(x.Value))
	case *AuditItem:
		if x == nil {
			return "null"
		}
		return formatAuditValue(*x)
	case []AuditItem:
		parts := make([]string, len(x))
		for i, item := range x {
			parts[i] = formatAuditValue(item)
		}
		return "[" + strings.Join(parts, ", ") + "]"
	case []any:
		parts := make([]string, len(x))
		for i, item := range x {
			parts[i] = formatAuditValue(item)
		}
		return "[" + strings.Join(parts, ", ") + "]"
	default:
		return marshalNoEscape(x)
	}
}
