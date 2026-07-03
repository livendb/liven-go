package main

import (
	"flag"
	"fmt"
	"os"

	"github.com/livendb/liven-go"
)

func main() {
	host := flag.String("host", "127.0.0.1", "Server host")
	port := flag.Int("port", 43121, "Server port")
	key := flag.String("key", "", "Auth key")
	flag.Parse()

	addr := fmt.Sprintf("%s:%d", *host, *port)
	if *key != "" {
		addr += "?auth_key=" + *key
	}

	fmt.Printf(`
╔══════════════════════════════════════════════════════╗
║           LivenDB Go Client Demo                     ║
╚══════════════════════════════════════════════════════╝
`)
	fmt.Printf("\n  Target: %s:%d", *host, *port)
	if *key != "" {
		fmt.Print(" (authenticated)")
	}
	fmt.Println()

	client, err := liven.Connect(addr)
	if err != nil {
		fmt.Printf("  ❌ Connection failed: %v\n", err)
		os.Exit(1)
	}
	defer client.Close()
	fmt.Println("  ✅ Connected to LivenDB")

	collection := "demo_users"

	// 1. CRUD
	fmt.Println("──────────────────────────────────────────────────────────")
	fmt.Println("  1. CRUD Operations")
	fmt.Println("──────────────────────────────────────────────────────────")

	client.DropStream(collection)
	fmt.Println("\n  ▸ Insert records")
	client.Insert(collection, "alice", map[string]interface{}{"name": "Alice", "email": "alice@example.com", "role": "admin", "age": 32})
	client.Insert(collection, "bob", map[string]interface{}{"name": "Bob", "email": "bob@example.com", "role": "editor", "age": 28})
	client.Insert(collection, "carol", map[string]interface{}{"name": "Carol", "email": "carol@example.com", "role": "viewer", "age": 45})
	client.Insert(collection, "dave", map[string]interface{}{"name": "Dave", "email": "dave@example.com", "role": "editor", "age": 23})
	client.Insert(collection, "eve", map[string]interface{}{"name": "Eve", "email": "eve@example.com", "role": "admin", "age": 38})
	fmt.Println("    Inserted 5 users ✅")

	fmt.Println("\n  ▸ Get single record")
	user, err := client.Get(collection, "alice")
	if err == nil && len(user) > 0 {
		fmt.Printf("    name:  %v\n", user[0].Value.Field("name"))
		fmt.Printf("    email: %v\n", user[0].Value.Field("email"))
	}

	fmt.Println("\n  ▸ Upsert")
	client.Upsert(collection, "alice", map[string]interface{}{"name": "Alice Smith", "email": "alice@newdomain.com", "role": "admin", "age": 33})
	updated, _ := client.Get(collection, "alice")
	if len(updated) > 0 {
		fmt.Printf("    name:  %v\n", updated[0].Value.Field("name"))
	}

	// 2. Pipeline
	fmt.Println("\n──────────────────────────────────────────────────────────")
	fmt.Println("  2. Pipeline Queries")
	fmt.Println("──────────────────────────────────────────────────────────")

	fmt.Println("\n  ▸ Filter: admins")
	admins, err := client.Filter(collection, liven.FilterField("role").Eq("admin"))
	if err == nil {
		keys := make([]string, len(admins))
		for i, r := range admins {
			keys[i] = r.Key
		}
		fmt.Printf("    Found %d admins: %v\n", len(admins), keys)
	}

	fmt.Println("\n  ▸ Count")
	count, err := client.Count(collection)
	if err == nil {
		fmt.Printf("    Count: %v\n", count)
	}

	// 3. Metadata
	fmt.Println("\n──────────────────────────────────────────────────────────")
	fmt.Println("  3. Server Metadata")
	fmt.Println("──────────────────────────────────────────────────────────")

	fmt.Println("\n  ▸ Streams")
	streams, err := client.Streams()
	if err == nil {
		names := make([]string, len(streams))
		for i, r := range streams {
			names[i] = r.StreamName
		}
		fmt.Printf("    Active: %v\n", names)
	}

	// 4. Cleanup
	fmt.Println("\n──────────────────────────────────────────────────────────")
	fmt.Println("  Cleanup")
	fmt.Println("──────────────────────────────────────────────────────────")
	client.DropStream(collection)
	fmt.Println("  ✅ Demo complete — connection closed.\n")
}
