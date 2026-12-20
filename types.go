package liven

import (
	"encoding/json"
	"fmt"
	"strings"
)

// ─── DataValue ─────────────────────────────────────────────────────────
// Internal format using tagged type/value pairs, matching the TS client.

type DataValue struct {
	Type  string      `msgpack:"-" json:"type"`
	Value interface{} `msgpack:"-" json:"value,omitempty"`
}

// Standard DataValue constructors.
func DVNull() DataValue         { return DataValue{Type: "Null"} }
func DVBool(v bool) DataValue   { return DataValue{Type: "Bool", Value: v} }
func DVInt(v int64) DataValue   { return DataValue{Type: "Int", Value: v} }
func DVUInt(v uint64) DataValue { return DataValue{Type: "UInt", Value: v} }
func DVFlt(v float64) DataValue { return DataValue{Type: "Float", Value: v} }
func DVStr(v string) DataValue  { return DataValue{Type: "String", Value: v} }
func DVBin(v []byte) DataValue  { return DataValue{Type: "Binary", Value: v} }
func DVArr(v []DataValue) DataValue {
	if v == nil {
		v = []DataValue{}
	}
	return DataValue{Type: "Array", Value: v}
}
func DVObj(v map[string]DataValue) DataValue {
	if v == nil {
		v = map[string]DataValue{}
	}
	return DataValue{Type: "Object", Value: v}
}
func DVVec(v []int8) DataValue {
	if v == nil {
		v = []int8{}
	}
	return DataValue{Type: "Vector", Value: v}
}

// Field extracts a named field from an Object DataValue,
// or from a String DataValue containing JSON.
func (dv DataValue) Field(name string) interface{} {
	if dv.Type == "Object" {
		m, ok := dv.Value.(map[string]DataValue)
		if !ok {
			return nil
		}
		sub, ok := m[name]
		if !ok {
			return nil
		}
		return dataValueToPlain(sub)
	}
	if dv.Type == "String" {
		s, ok := dv.Value.(string)
		if !ok {
			return dv.Value
		}
		var obj map[string]interface{}
		if err := json.Unmarshal([]byte(s), &obj); err != nil {
			return s
		}
		return obj[name]
	}
	if dv.Type == "Int" || dv.Type == "UInt" || dv.Type == "Float" || dv.Type == "Bool" {
		return dv.Value
	}
	return nil
}

// dataValueToPlain converts an internal DataValue into a plain Go value.
func dataValueToPlain(dv DataValue) interface{} {
	switch dv.Type {
	case "String", "Int", "UInt", "Float", "Bool":
		return dv.Value
	case "Null":
		return nil
	case "Array":
		arr, ok := dv.Value.([]DataValue)
		if !ok {
			return nil
		}
		out := make([]interface{}, len(arr))
		for i, item := range arr {
			out[i] = dataValueToPlain(item)
		}
		return out
	case "Object":
		obj, ok := dv.Value.(map[string]DataValue)
		if !ok {
			return nil
		}
		out := make(map[string]interface{}, len(obj))
		for k, item := range obj {
			out[k] = dataValueToPlain(item)
		}
		return out
	case "Vector":
		return dv.Value
	case "Binary":
		return dv.Value
	default:
		return dv.Value
	}
}

// MemoryInput is a memory record for Remember.
// Text and Embedding are required; ID is generated when empty and TTL is in milliseconds.
type MemoryInput struct {
	ID        string      `json:"id,omitempty"`
	Text      string      `json:"text"`
	Embedding []float32   `json:"embedding"`
	Metadata  interface{} `json:"metadata,omitempty"`
	TTL       *uint64     `json:"ttl,omitempty"`
}

// ─── Record ────────────────────────────────────────────────────────────

type LivenRecord struct {
	SequenceID uint64    `msgpack:"-" json:"sequence_id"`
	Timestamp  int64     `msgpack:"-" json:"timestamp"`
	TypeTag    uint8     `msgpack:"-" json:"type_tag"`
	Flags      uint8     `msgpack:"-" json:"flags"`
	StreamName string    `msgpack:"-" json:"stream_name"`
	Key        string    `msgpack:"-" json:"key"`
	Value      DataValue `msgpack:"-" json:"value"`
}

// ─── Frame ─────────────────────────────────────────────────────────────

type LivenFrame struct {
	Type            string        `msgpack:"-" json:"type"`
	Query           string        `msgpack:"-" json:"query,omitempty"`
	Records         []LivenRecord `msgpack:"-" json:"records,omitempty"`
	ClientID        string        `msgpack:"-" json:"client_id,omitempty"`
	ProtocolVersion *uint8        `msgpack:"-" json:"protocol_version,omitempty"`
	Message         string        `msgpack:"-" json:"message,omitempty"`
	Values          []int8        `msgpack:"-" json:"values,omitempty"`
}

// ─── Wire format normalization ────────────────────────────────────────

// normalizeRecord converts a wire-format record (tuple array or object map)
// into a LivenRecord with normalized DataValue.
func normalizeRecord(raw interface{}) LivenRecord {
	switch r := raw.(type) {
	case []interface{}:
		if len(r) >= 7 {
			return LivenRecord{
				SequenceID: toUint64(r[0]),
				Timestamp:  toInt64(r[1]),
				TypeTag:    toUint8(r[2]),
				Flags:      toUint8(r[3]),
				StreamName: toString(r[4]),
				Key:        toString(r[5]),
				Value:      normalizeDataValue(r[6]),
			}
		}
	case map[string]interface{}:
		return LivenRecord{
			SequenceID: toUint64(r["sequence_id"]),
			Timestamp:  toInt64(r["timestamp"]),
			TypeTag:    toUint8(r["type_tag"]),
			Flags:      toUint8(r["flags"]),
			StreamName: toString(r["stream_name"]),
			Key:        toString(r["key"]),
			Value:      normalizeDataValue(r["value"]),
		}
	}
	return LivenRecord{}
}

// normalizeDataValue converts a raw decoded msgpack value from
// rmp_serde externally tagged format into our internal DataValue.
func normalizeDataValue(raw interface{}) DataValue {
	if raw == nil {
		return DVNull()
	}
	if s, ok := raw.(string); ok {
		if s == "Null" {
			return DVNull()
		}
		// Unit variant strings like "Ok" – treat as Null
		return DVNull()
	}
	m, ok := raw.(map[string]interface{})
	if !ok {
		return DVNull()
	}
	// Check if already internal format
	if t, hasType := m["type"]; hasType {
		if _, hasVal := m["value"]; hasVal {
			if ts, ok := t.(string); ok {
				return DataValue{Type: ts, Value: m["value"]}
			}
		}
	}
	if len(m) != 1 {
		return DVStr(fmt.Sprintf("%v", raw))
	}
	for variant, inner := range m {
		switch variant {
		case "Null":
			return DVNull()
		case "Bool":
			return DVBool(toBool(inner))
		case "Int":
			return DVInt(toInt64(inner))
		case "UInt":
			return DVUInt(toUint64(inner))
		case "Float":
			return DVFlt(toFloat64(inner))
		case "String":
			return DVStr(toString(inner))
		case "Binary":
			arr, _ := inner.([]interface{})
			b := make([]byte, len(arr))
			for i, v := range arr {
				b[i] = byte(toInt(v) & 0xFF)
			}
			return DVBin(b)
		case "Array":
			arr, _ := inner.([]interface{})
			dvs := make([]DataValue, len(arr))
			for i, v := range arr {
				dvs[i] = normalizeDataValue(v)
			}
			return DVArr(dvs)
		case "Object":
			obj, _ := inner.(map[string]interface{})
			m2 := make(map[string]DataValue, len(obj))
			for k, v := range obj {
				m2[k] = normalizeDataValue(v)
			}
			return DVObj(m2)
		case "Vector":
			arr, _ := inner.([]interface{})
			vec := make([]int8, len(arr))
			for i, v := range arr {
				vec[i] = int8(toInt(v) & 0xFF)
			}
			return DVVec(vec)
		default:
			return DVStr(fmt.Sprintf("%v", raw))
		}
	}
	return DVNull()
}

// denormalizeDataValue converts internal DataValue to rmp_serde format.
func denormalizeDataValue(dv DataValue) interface{} {
	switch dv.Type {
	case "Null":
		return "Null"
	case "Bool":
		return map[string]interface{}{"Bool": toBool(dv.Value)}
	case "Int":
		return map[string]interface{}{"Int": toInt64(dv.Value)}
	case "UInt":
		return map[string]interface{}{"UInt": toUint64(dv.Value)}
	case "Float":
		return map[string]interface{}{"Float": toFloat64(dv.Value)}
	case "String":
		return map[string]interface{}{"String": toString(dv.Value)}
	case "Binary":
		b, _ := dv.Value.([]byte)
		vals := make([]int, len(b))
		for i, v := range b {
			vals[i] = int(v)
		}
		return map[string]interface{}{"Binary": vals}
	case "Array":
		arr, _ := dv.Value.([]DataValue)
		out := make([]interface{}, len(arr))
		for i, v := range arr {
			out[i] = denormalizeDataValue(v)
		}
		return map[string]interface{}{"Array": out}
	case "Object":
		obj, _ := dv.Value.(map[string]DataValue)
		out := make(map[string]interface{}, len(obj))
		for k, v := range obj {
			out[k] = denormalizeDataValue(v)
		}
		return map[string]interface{}{"Object": out}
	case "Vector":
		vec, _ := dv.Value.([]int8)
		vals := make([]int, len(vec))
		for i, v := range vec {
			vals[i] = int(v)
		}
		return map[string]interface{}{"Vector": vals}
	default:
		return map[string]interface{}{"String": fmt.Sprintf("%v", dv)}
	}
}

// ─── Type conversion helpers ──────────────────────────────────────────

func toUint64(v interface{}) uint64 {
	switch x := v.(type) {
	case uint64:
		return x
	case int64:
		return uint64(x)
	case int:
		return uint64(x)
	case float64:
		return uint64(x)
	case uint32:
		return uint64(x)
	case int32:
		return uint64(x)
	}
	return 0
}

func toInt64(v interface{}) int64 {
	switch x := v.(type) {
	case int64:
		return x
	case int:
		return int64(x)
	case float64:
		return int64(x)
	case uint64:
		return int64(x)
	case int32:
		return int64(x)
	case uint32:
		return int64(x)
	}
	return 0
}

func toInt(v interface{}) int {
	return int(toInt64(v))
}

func toUint8(v interface{}) uint8 {
	return uint8(toInt(v))
}

func toFloat64(v interface{}) float64 {
	switch x := v.(type) {
	case float64:
		return x
	case int64:
		return float64(x)
	case int:
		return float64(x)
	case uint64:
		return float64(x)
	}
	return 0
}

func toBool(v interface{}) bool {
	b, _ := v.(bool)
	return b
}

func toString(v interface{}) string {
	if v == nil {
		return ""
	}
	s, _ := v.(string)
	return s
}

// ─── Record rendering ─────────────────────────────────────────────────

func (r LivenRecord) String() string {
	var b strings.Builder
	b.WriteString(fmt.Sprintf("Record{seq=%d, ts=%d, stream=%q, key=%q, value=%s",
		r.SequenceID, r.Timestamp, r.StreamName, r.Key, dvSummary(r.Value)))
	b.WriteString("}")
	return b.String()
}

func dvSummary(dv DataValue) string {
	switch dv.Type {
	case "Null":
		return "null"
	case "String":
		return fmt.Sprintf("%q", toString(dv.Value))
	case "Int":
		return fmt.Sprintf("%d", toInt64(dv.Value))
	case "UInt":
		return fmt.Sprintf("%d", toUint64(dv.Value))
	case "Float":
		return fmt.Sprintf("%v", dv.Value)
	case "Bool":
		return fmt.Sprintf("%v", dv.Value)
	case "Array":
		return fmt.Sprintf("[%d items]", len(dv.Value.([]DataValue)))
	case "Object":
		return fmt.Sprintf("{%d fields}", len(dv.Value.(map[string]DataValue)))
	case "Vector":
		return fmt.Sprintf("vec[%d]", len(dv.Value.([]int8)))
	default:
		return dv.Type
	}
}
