package liven

import (
	"encoding/binary"
	"fmt"
	"net"

	"github.com/vmihailenco/msgpack/v5"
)

// Wire protocol constants.
const (
	ProtocolVersion      = 0x01
	DiscriminatorMsgpack = 0x02
	DiscriminatorVector  = 0x03
	HeaderSize           = 5
)

// ─── Encode ───────────────────────────────────────────────────────────

// EncodeFrame encodes a LivenFrame into a framed byte buffer.
func EncodeFrame(frame LivenFrame) ([]byte, error) {
	var payload []byte

	if frame.Type == "Vector" {
		// Raw vector bytes with discriminator 0x03
		payload = append(payload, DiscriminatorVector)
		for _, v := range frame.Values {
			payload = append(payload, byte(v))
		}
	} else {
		// Msgpack-encoded with discriminator 0x02
		wireData := frameToMsgpack(frame)
		serialized, err := msgpack.Marshal(wireData)
		if err != nil {
			return nil, fmt.Errorf("msgpack encode: %w", err)
		}
		payload = append([]byte{DiscriminatorMsgpack}, serialized...)
	}

	header := make([]byte, HeaderSize)
	header[0] = ProtocolVersion
	binary.BigEndian.PutUint32(header[1:5], uint32(len(payload)))
	return append(header, payload...), nil
}

// frameToMsgpack converts a LivenFrame to msgpack-serializable format
// using serde externally tagged enum representation.
func frameToMsgpack(frame LivenFrame) interface{} {
	switch frame.Type {
	case "Query":
		return map[string]interface{}{"Query": frame.Query}
	case "Records":
		recs := make([]interface{}, len(frame.Records))
		for i, r := range frame.Records {
			recs[i] = recordToWire(r)
		}
		return map[string]interface{}{"Records": recs}
	case "Connect":
		pv := uint8(1)
		if frame.ProtocolVersion != nil {
			pv = *frame.ProtocolVersion
		}
		return map[string]interface{}{
			"Connect": map[string]interface{}{
				"client_id":         frame.ClientID,
				"protocol_version": pv,
			},
		}
	case "Ok":
		return "Ok"
	case "Err":
		return map[string]interface{}{"Err": frame.Message}
	case "Vector":
		return map[string]interface{}{"Vector": frame.Values}
	}
	return nil
}

// recordToWire converts a LivenRecord to wire tuple format.
func recordToWire(r LivenRecord) []interface{} {
	return []interface{}{
		r.SequenceID,
		r.Timestamp,
		r.TypeTag,
		r.Flags,
		r.StreamName,
		r.Key,
		denormalizeDataValue(r.Value),
	}
}

// ─── Decode ───────────────────────────────────────────────────────────

// ReadFrame reads one complete frame from a TCP connection.
func ReadFrame(conn net.Conn) (LivenFrame, error) {
	header := make([]byte, HeaderSize)
	if _, err := readExact(conn, header); err != nil {
		return LivenFrame{}, fmt.Errorf("read header: %w", err)
	}

	version := header[0]
	payloadLen := binary.BigEndian.Uint32(header[1:5])

	payload := make([]byte, payloadLen)
	if _, err := readExact(conn, payload); err != nil {
		return LivenFrame{}, fmt.Errorf("read payload: %w", err)
	}

	if version != ProtocolVersion {
		return decodeV0(payload), nil
	}
	return decodePayload(payload), nil
}

func readExact(conn net.Conn, buf []byte) (int, error) {
	total := 0
	for total < len(buf) {
		n, err := conn.Read(buf[total:])
		if err != nil {
			return total, err
		}
		if n == 0 {
			return total, fmt.Errorf("connection closed")
		}
		total += n
	}
	return total, nil
}

func decodePayload(payload []byte) LivenFrame {
	if len(payload) == 0 {
		return LivenFrame{Type: "Err", Message: "empty frame"}
	}

	discriminator := payload[0]
	data := payload[1:]

	if discriminator == DiscriminatorVector {
		vals := make([]int8, len(data))
		for i, b := range data {
			vals[i] = int8(b)
		}
		return LivenFrame{Type: "Vector", Values: vals}
	}

	var decoded interface{}
	if err := msgpack.Unmarshal(data, &decoded); err != nil {
		return LivenFrame{Type: "Err", Message: fmt.Sprintf("msgpack decode: %v", err)}
	}

	return decodeFrame(decoded)
}

func decodeV0(payload []byte) LivenFrame {
	var decoded interface{}
	if err := msgpack.Unmarshal(payload, &decoded); err != nil {
		return LivenFrame{Type: "Err", Message: fmt.Sprintf("msgpack decode: %v", err)}
	}
	return decodeFrame(decoded)
}

// decodeFrame converts a decoded msgpack value to a LivenFrame.
// Handles serde externally tagged enum representation.
func decodeFrame(decoded interface{}) LivenFrame {
	if s, ok := decoded.(string); ok && s == "Ok" {
		return LivenFrame{Type: "Ok"}
	}
	m, ok := decoded.(map[string]interface{})
	if !ok {
		return LivenFrame{Type: "Err", Message: fmt.Sprintf("unknown frame: %v", decoded)}
	}
	if q, ok := m["Query"]; ok {
		if qs, ok := q.(string); ok {
			return LivenFrame{Type: "Query", Query: qs}
		}
	}
	if r, ok := m["Records"]; ok {
		if ra, ok := r.([]interface{}); ok {
			recs := make([]LivenRecord, len(ra))
			for i, raw := range ra {
				recs[i] = normalizeRecord(raw)
			}
			return LivenFrame{Type: "Records", Records: recs}
		}
	}
	if c, ok := m["Connect"]; ok {
		if cm, ok := c.(map[string]interface{}); ok {
			frame := LivenFrame{Type: "Connect", ClientID: toString(cm["client_id"])}
			if pv, ok := cm["protocol_version"]; ok {
				v := uint8(toInt(pv))
				frame.ProtocolVersion = &v
			}
			return frame
		}
	}
	if e, ok := m["Err"]; ok {
		return LivenFrame{Type: "Err", Message: toString(e)}
	}
	return LivenFrame{Type: "Err", Message: fmt.Sprintf("unknown frame: %v", decoded)}
}
