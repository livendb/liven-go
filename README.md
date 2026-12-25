# liven-go

<p align="center">
  <a href="https://github.com/livendb/liven/actions/workflows/release.yml">
    <img src="https://img.shields.io/github/actions/workflow/status/livendb/liven/release.yml?branch=main&label=Build&logo=github" alt="Build">
  </a>
  <a href="https://github.com/livendb/liven/pkgs/container/liven">
    <img src="https://img.shields.io/badge/ghcr.io-liven-blue?logo=docker" alt="GHCR">
  </a>
  <a href="https://crates.io/crates/liven">
    <img src="https://img.shields.io/crates/v/liven?logo=rust&label=crates.io" alt="crates.io">
  </a>
  <a href="https://www.npmjs.com/package/@livendb/liven-client">
    <img src="https://img.shields.io/npm/v/@livendb/liven-client?logo=npm" alt="npm">
  </a>
  <a href="https://pypi.org/project/liven-client">
    <img src="https://img.shields.io/pypi/v/liven-client?logo=pypi" alt="PyPi">
  </a>
  <a href="https://pkg.go.dev/github.com/livendb/liven-go">
    <img src="https://pkg.go.dev/badge/github.com/livendb/liven-go.svg" alt="Go">
  </a>
</p>

[![License: MIT](https://img.shields.io/badge/license-MIT-blue.svg)](LICENSE)

Go client SDK for [LivenDB](https://livendb.com)

```go
package main

import (
    "fmt"
    "github.com/livendb/liven-go"
)

func main() {
    client, err := liven.Connect("127.0.0.1:43121")
    if err != nil { panic(err) }
    defer client.Close()

    client.Insert("users", "u1", map[string]interface{}{"name": "Alice"})
    user, _ := client.Get("users", "u1")
    fmt.Println(user[0].Value.Field("name"))
    // → Alice
}
```

---

## Installation

```bash
go get github.com/livendb/liven-go@v0.1.1
```

Requires liven 0.3.0 or later for object memory results (older servers still work through the string fallback).

## Quick Start

### 1. Connect

```go
import "github.com/livendb/liven-go"

// Default port 43121
client, err := liven.Connect("localhost")

// With auth key
client, err := liven.Connect("localhost:43121?auth_key=your-api-key")
```

### 2. CRUD

```go
client.Insert("events", "e1", map[string]interface{}{"type": "click"})
client.Upsert("events", "e1", map[string]interface{}{"type": "click", "value": 99})
client.Update("users", "u1", map[string]interface{}{"last_login": 1234567890})
record, _ := client.Get("users", "u1")
client.Delete("events", "e1")
client.Clear("sessions")
client.DropStream("old_data")
```

### 3. Batch

```go
client.InsertMany("events", [][2]interface{}{
    {"e1", map[string]interface{}{"type": "click"}},
    {"e2", map[string]interface{}{"type": "view"}},
})
```

### 4. Pipeline

```go
results, err := client.Run(
    liven.NewPipeline("orders").
        Filter(liven.FilterField("amount").Gte(100)).
        Filter(liven.FilterField("status").Eq("completed")).
        Sort("amount", true).
        Limit(10),
)
```

### 5. Shorthand

```go
client.Filter("events", liven.FilterField("type").Eq("click"))
client.Limit("events", 50)
client.Count("events")
client.Sort("orders", "total", true)
client.Page("events", 1, 25)
client.PageCursor("feed", "cursor_abc", 25)
client.Map("users", []string{"name", "email"})
client.Window("pageviews", 60000, "count")
client.Group("events", "type", []string{"count", "sum(value)"})
client.Distinct("visitors", "ip_address")
client.VectorFilter("documents", "embedding", []int8{1, 0, -1}, 0.75)
```

### 6. Joins

```go
client.Enrich("orders", "users", "user_id")
client.Correlate("events", "sessions", "session_id", 5000)
client.Chain("reviews", "orders", "order_id")
client.Sequence("events", []liven.FilterExpr{
    liven.FilterField("type").Eq("login"),
    liven.FilterField("type").Eq("purchase"),
}, 300000)
```

### 7. Mutations

```go
client.RunUpdate(
    liven.NewPipeline("events").Filter(liven.FilterField("status").Eq("pending")),
    map[string]interface{}{"status": "processed"},
)
client.RunDelete(
    liven.NewPipeline("events").Filter(liven.FilterField("type").Eq("temp")),
)
```

### 8. Agent Memory

Memory commands work on the default namespace; the stream is usually `memories`.
Pass embeddings from your own model as `[]float32`.

```go
// Remember (ID is optional)
ttl := uint64(86_400_000) // optional, milliseconds
client.Remember("memories", liven.MemoryInput{
    ID:        "m1",
    Text:      "prefers email",
    Embedding: []float32{0.12, -0.4, 0.33},
    Metadata:  map[string]interface{}{"user": "u_123"},
    TTL:       &ttl, // use a pointer to send an explicit 0
})

// Recall by meaning (best first, each hit carries _score)
hits, _ := client.Recall("memories", []float32{0.12, -0.4, 0.33}, 5)
if len(hits) > 0 {
    text := hits[0].Value.Field("text")
    score := hits[0].Value.Field("_score")
    meta := hits[0].Value.Field("metadata") // map[string]interface{}
    _, _, _ = text, score, meta
}

// Recall, then filter and limit with the Pipeline builder
forUser, _ := client.Run(
    liven.NewPipeline("memories").
        Recall([]float32{0.12, -0.4, 0.33}, 20).
        Filter(liven.FilterField("metadata.user").Eq("u_123")).
        Limit(5),
)

// Versions of a memory, including the forget tombstone
versions, _ := client.History("memories")

// Forget a memory
client.Forget("memories", "m1")
```

### 9. Vector Search

```go
// Keep records above a cosine threshold
client.VectorFilter("documents", "embedding", []int8{12, -5, 9}, 0.8)

// Top-k most similar records, ordered best first with _score
client.VectorSearch("documents", "embedding", []int8{12, -5, 9}, 10)
```

Vector stages take int8 values (`-128..127`). For `f32` embeddings, use agent
memory `Recall` instead.

### 10. Metadata

```go
streams, _ := client.Streams()
status, _ := client.Status()
```

### 11. Administration

```go
// Hot backup into the configured backup root (admin)
client.Backup("nightly")

// Explain a query without running it
plan, _ := client.Explain(`from("events") | limit(10)`)

// Tenant key rotation and irreversible erasure (admin)
client.RotateTenantKey("acme")
client.ShredTenant("acme")
```

### 12. Raw DSL

```go
results, _ := client.Query(`from("users") | count()`)
```

## Development

```bash
go test ./...
go run examples/demo.go
go run examples/demo.go --key your-api-key

# Run the memory integration test against a live server
LIVEN_TEST_ADDR=127.0.0.1:43121 go test -run TestMemoryIntegration ./...
```

Unit tests run without a server. Integration tests skip unless `LIVEN_TEST_ADDR`
points at a reachable LivenDB server.

## License

MIT
