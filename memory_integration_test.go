package liven

import (
	"fmt"
	"os"
	"testing"
	"time"
)

func TestMemoryIntegration(t *testing.T) {
	addr := os.Getenv("LIVEN_TEST_ADDR")
	if addr == "" {
		t.Skip("set LIVEN_TEST_ADDR=127.0.0.1:43121 to run against a live LivenDB server")
	}
	client, err := Connect(addr)
	if err != nil {
		t.Skipf("LivenDB server not available at %s: %v", addr, err)
	}
	defer client.Close()

	stream := fmt.Sprintf("memories_go_test_%d", time.Now().UnixNano())
	defer func() { _, _ = client.DropStream(stream) }()

	id := fmt.Sprintf("m%d", time.Now().UnixNano())
	embedding := []float32{0.12, -0.4, 0.33, 1e-7}
	ttl := uint64(60_000)
	remembered, err := client.Remember(stream, MemoryInput{
		ID:        id,
		Text:      "prefers email",
		Embedding: embedding,
		Metadata:  map[string]interface{}{"user": "u_123"},
		TTL:       &ttl,
	})
	if err != nil {
		t.Fatalf("remember: %v", err)
	}
	if len(remembered) != 1 || remembered[0].Value.Field("id") != id {
		t.Fatalf("remember result = %+v", remembered)
	}

	hits, err := client.Recall(stream, embedding, 5)
	if err != nil {
		t.Fatalf("recall: %v", err)
	}
	if len(hits) != 1 || hits[0].Key != id {
		t.Fatalf("recall result = %+v", hits)
	}
	if hits[0].Value.Field("text") != "prefers email" {
		t.Fatalf("text = %v", hits[0].Value.Field("text"))
	}
	if score, ok := hits[0].Value.Field("_score").(float64); !ok || score <= 0.99 {
		t.Fatalf("_score = %v", hits[0].Value.Field("_score"))
	}
	if meta, ok := hits[0].Value.Field("metadata").(map[string]interface{}); !ok || meta["user"] != "u_123" {
		t.Fatalf("metadata = %#v", hits[0].Value.Field("metadata"))
	}

	forgotten, err := client.Forget(stream, id)
	if err != nil {
		t.Fatalf("forget: %v", err)
	}
	if len(forgotten) != 1 || forgotten[0].Value.Field("forgotten") != true {
		t.Fatalf("forget result = %+v", forgotten)
	}
	hits, err = client.Recall(stream, embedding, 5)
	if err != nil {
		t.Fatalf("recall after forget: %v", err)
	}
	if len(hits) != 0 {
		t.Fatalf("forgot memory still recalled: %+v", hits)
	}

	history, err := client.History(stream)
	if err != nil {
		t.Fatalf("history: %v", err)
	}
	if len(history) != 2 {
		t.Fatalf("history length = %d, want 2", len(history))
	}
}
