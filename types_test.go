package liven

import (
	"strings"
	"testing"
)

func TestMemoryInputTTLZeroSerializes(t *testing.T) {
	zero := uint64(0)
	got := jsonEncode(MemoryInput{
		Text:      "t",
		Embedding: []float32{1},
		TTL:       &zero,
	})
	if !strings.Contains(got, `"ttl":0`) {
		t.Fatalf("explicit ttl 0 must be serialized, got %s", got)
	}
	omitted := jsonEncode(MemoryInput{Text: "t", Embedding: []float32{1}})
	if strings.Contains(omitted, `"ttl"`) {
		t.Fatalf("nil ttl must be omitted, got %s", omitted)
	}
}

func TestDataValueFieldObjectAndStringFallback(t *testing.T) {
	obj := DVObj(map[string]DataValue{
		"text":     DVStr("hello"),
		"metadata": DVObj(map[string]DataValue{"user": DVStr("u_1")}),
		"_score":   DVFlt(0.9),
	})
	if got := obj.Field("text"); got != "hello" {
		t.Fatalf("text = %v", got)
	}
	meta, ok := obj.Field("metadata").(map[string]interface{})
	if !ok || meta["user"] != "u_1" {
		t.Fatalf("metadata = %#v", obj.Field("metadata"))
	}
	if got := obj.Field("_score"); got != 0.9 {
		t.Fatalf("_score = %v", got)
	}

	legacy := DVStr(`{"id":"m1","forgotten":true}`)
	if got := legacy.Field("id"); got != "m1" {
		t.Fatalf("legacy id = %v", got)
	}
	if got := legacy.Field("forgotten"); got != true {
		t.Fatalf("legacy forgotten = %v", got)
	}
}
