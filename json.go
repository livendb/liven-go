package liven

import (
	"bytes"
	"encoding/json"
	"strings"
)

func jsonEncode(v interface{}) string {
	var buf bytes.Buffer
	enc := json.NewEncoder(&buf)
	enc.SetEscapeHTML(false)
	if err := enc.Encode(v); err != nil {
		return "null"
	}
	return strings.TrimSuffix(buf.String(), "\n")
}

func quote(s string) string {
	return jsonEncode(s)
}
