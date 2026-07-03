# liven-go

[![Go Reference](https://pkg.go.dev/badge/github.com/livendb/liven-go.svg)](https://pkg.go.dev/github.com/livendb/liven-go)
[![License: MIT](https://img.shields.io/badge/license-MIT-blue.svg)](LICENSE)

Go client SDK for [LivenDB](https://livendb.com) — communicates over the native TCP wire protocol using msgpack frames.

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
go get github.com/livendb/liven-go
```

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

### 8. Metadata

```go
streams, _ := client.Streams()
status, _ := client.Status()
```

### 9. Raw DSL

```go
results, _ := client.Query(`from("users") | count()`)
```

## Development

```bash
go test ./...
go run examples/demo.go
go run examples/demo.go --key your-api-key
```

## License

MIT
