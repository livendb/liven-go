package liven

import (
	"fmt"
	"net"
	"net/url"
	"strconv"
	"strings"
	"time"
)

// LivenClient is a native wire protocol client for LivenDB.
//
// Usage:
//
//	client, err := liven.Connect("127.0.0.1:43121")
//	if err != nil { ... }
//	defer client.Close()
//
//	client.Insert("users", "u1", map[string]interface{}{"name": "Alice"})
//	records, _ := client.Get("users", "u1")
type LivenClient struct {
	conn net.Conn
}

// ─── Connection ───────────────────────────────────────────────────────

// Connect connects to a Liven server over TCP.
// Supports optional auth_key via URL query: "host:port?auth_key=xxx"
func Connect(addr string) (*LivenClient, error) {
	host := addr
	var authKey string

	if idx := strings.Index(addr, "?"); idx != -1 {
		host = addr[:idx]
		values, err := url.ParseQuery(addr[idx+1:])
		if err == nil {
			authKey = values.Get("auth_key")
		}
	}

	hostname := "127.0.0.1"
	port := 43121
	if strings.Contains(host, ":") {
		parts := strings.Split(host, ":")
		hostname = parts[0]
		if len(parts) > 1 {
			if p, err := strconv.Atoi(parts[1]); err == nil {
				port = p
			}
		}
	}

	conn, err := net.DialTimeout("tcp", net.JoinHostPort(hostname, strconv.Itoa(port)), 10*time.Second)
	if err != nil {
		return nil, fmt.Errorf("connect: %w", err)
	}

	// Enable TCP_NODELAY
	if tcp, ok := conn.(*net.TCPConn); ok {
		tcp.SetNoDelay(true)
	}

	client := &LivenClient{conn: conn}

	if authKey != "" {
		frame := LivenFrame{Type: "Connect", ClientID: authKey}
		data, err := EncodeFrame(frame)
		if err != nil {
			conn.Close()
			return nil, fmt.Errorf("encode connect: %w", err)
		}
		if _, err := conn.Write(data); err != nil {
			conn.Close()
			return nil, fmt.Errorf("send connect: %w", err)
		}
		resp, err := ReadFrame(conn)
		if err != nil {
			conn.Close()
			return nil, fmt.Errorf("read auth response: %w", err)
		}
		if resp.Type == "Err" {
			conn.Close()
			return nil, fmt.Errorf("authentication failed: %s", resp.Message)
		}
		if resp.Type != "Ok" {
			conn.Close()
			return nil, fmt.Errorf("expected Ok during auth, got: %s", resp.Type)
		}
	}

	return client, nil
}

// Close closes the connection.
func (c *LivenClient) Close() error {
	return c.conn.Close()
}

// ─── Raw query execution ──────────────────────────────────────────────

// Query sends a raw LIVEN DSL string and returns parsed records.
func (c *LivenClient) Query(dsl string) ([]LivenRecord, error) {
	frame := LivenFrame{Type: "Query", Query: dsl}
	data, err := EncodeFrame(frame)
	if err != nil {
		return nil, fmt.Errorf("encode query: %w", err)
	}
	if _, err := c.conn.Write(data); err != nil {
		return nil, fmt.Errorf("send query: %w", err)
	}
	resp, err := ReadFrame(c.conn)
	if err != nil {
		return nil, fmt.Errorf("read response: %w", err)
	}
	if resp.Type == "Err" {
		return nil, fmt.Errorf("query error: %s", resp.Message)
	}
	if resp.Type == "Ok" {
		return []LivenRecord{}, nil
	}
	if resp.Type == "Records" {
		return resp.Records, nil
	}
	return nil, fmt.Errorf("unexpected response: %s", resp.Type)
}

// ─── CRUD operations ──────────────────────────────────────────────────

func (c *LivenClient) Insert(stream, key string, value interface{}) ([]LivenRecord, error) {
	return c.Query(Insert(stream, key, value))
}

func (c *LivenClient) Upsert(stream, key string, value interface{}) ([]LivenRecord, error) {
	return c.Query(Upsert(stream, key, value))
}

func (c *LivenClient) Update(stream, key string, value interface{}) ([]LivenRecord, error) {
	return c.Query(Update(stream, key, value))
}

func (c *LivenClient) Delete(stream, key string) ([]LivenRecord, error) {
	return c.Query(Delete(stream, key))
}

func (c *LivenClient) Get(stream, key string) ([]LivenRecord, error) {
	return c.Query(NewPipeline(stream).Get(key).Build())
}

func (c *LivenClient) Clear(stream string) ([]LivenRecord, error) {
	return c.Query(Clear(stream))
}

func (c *LivenClient) DropStream(stream string) ([]LivenRecord, error) {
	return c.Query(Drop(stream))
}

func (c *LivenClient) InsertMany(stream string, batch [][2]interface{}) ([]LivenRecord, error) {
	return c.Query(InsertBatch(stream, batch))
}

func (c *LivenClient) UpsertMany(stream string, batch [][2]interface{}) ([]LivenRecord, error) {
	return c.Query(UpsertBatch(stream, batch))
}

// ─── Agent memory ─────────────────────────────────────────────────────

func (c *LivenClient) Remember(stream string, memory MemoryInput) ([]LivenRecord, error) {
	return c.Query(Remember(stream, memory))
}

func (c *LivenClient) Recall(stream string, embedding []float32, k int) ([]LivenRecord, error) {
	return c.Query(Recall(stream, embedding, k))
}

func (c *LivenClient) Forget(stream, id string) ([]LivenRecord, error) {
	return c.Query(Forget(stream, id))
}

func (c *LivenClient) History(stream string) ([]LivenRecord, error) {
	return c.Query(NewPipeline(stream).History().Build())
}

// ─── Metadata ─────────────────────────────────────────────────────────

func (c *LivenClient) Streams() ([]LivenRecord, error) {
	return c.Query(ListStreams())
}

func (c *LivenClient) Status() ([]LivenRecord, error) {
	return c.Query(Status())
}

// ─── Pipeline operations (shorthand) ──────────────────────────────────

func (c *LivenClient) Filter(stream string, filter FilterExpr) ([]LivenRecord, error) {
	return c.Query(NewPipeline(stream).Filter(filter).Build())
}

func (c *LivenClient) Limit(stream string, count int) ([]LivenRecord, error) {
	return c.Query(NewPipeline(stream).Limit(count).Build())
}

func (c *LivenClient) Count(stream string) ([]LivenRecord, error) {
	return c.Query(NewPipeline(stream).Count().Build())
}

func (c *LivenClient) Sort(stream, field string, descending bool) ([]LivenRecord, error) {
	return c.Query(NewPipeline(stream).Sort(field, descending).Build())
}

func (c *LivenClient) Page(stream string, pageNum, pageSize int) ([]LivenRecord, error) {
	return c.Query(NewPipeline(stream).Page(pageNum, pageSize).Build())
}

func (c *LivenClient) PageCursor(stream, cursor string, pageSize int) ([]LivenRecord, error) {
	return c.Query(NewPipeline(stream).PageCursor(cursor, pageSize).Build())
}

func (c *LivenClient) Map(stream string, fields []string) ([]LivenRecord, error) {
	return c.Query(NewPipeline(stream).Map(fields).Build())
}

func (c *LivenClient) Window(stream string, durationMs uint64, strategy string) ([]LivenRecord, error) {
	return c.Query(NewPipeline(stream).Window(durationMs, strategy).Build())
}

func (c *LivenClient) Group(stream, field string, aggregations []string) ([]LivenRecord, error) {
	return c.Query(NewPipeline(stream).Group(field, aggregations).Build())
}

func (c *LivenClient) Distinct(stream, field string) ([]LivenRecord, error) {
	return c.Query(NewPipeline(stream).Distinct(field).Build())
}

func (c *LivenClient) VectorFilter(stream, field string, queryVector []int8, threshold float64) ([]LivenRecord, error) {
	return c.Query(NewPipeline(stream).VectorFilter(field, queryVector, threshold).Build())
}

func (c *LivenClient) VectorSearch(stream, field string, queryVector []int8, topK int) ([]LivenRecord, error) {
	return c.Query(NewPipeline(stream).VectorSearch(field, queryVector, topK).Build())
}

func (c *LivenClient) Enrich(stream, sourceStream, joinKey string) ([]LivenRecord, error) {
	return c.Query(NewPipeline(stream).Enrich(sourceStream, joinKey).Build())
}

func (c *LivenClient) Correlate(stream, sourceStream, joinKey string, withinMs uint64) ([]LivenRecord, error) {
	return c.Query(NewPipeline(stream).Correlate(sourceStream, joinKey, withinMs).Build())
}

func (c *LivenClient) Chain(stream, targetStream, joinKey string) ([]LivenRecord, error) {
	return c.Query(NewPipeline(stream).Chain(targetStream, joinKey).Build())
}

func (c *LivenClient) Sequence(stream string, steps []FilterExpr, withinMs uint64) ([]LivenRecord, error) {
	return c.Query(NewPipeline(stream).Sequence(steps, withinMs).Build())
}

// ─── Administration ───────────────────────────────────────────────────

func (c *LivenClient) Explain(dsl string) ([]LivenRecord, error) {
	return c.Query(Explain(dsl))
}

func (c *LivenClient) Backup(name string) ([]LivenRecord, error) {
	return c.Query(Backup(name))
}

func (c *LivenClient) ShredTenant(tenant string) ([]LivenRecord, error) {
	return c.Query(ShredTenant(tenant))
}

func (c *LivenClient) RotateTenantKey(tenant string) ([]LivenRecord, error) {
	return c.Query(RotateTenantKey(tenant))
}

// ─── Pipeline execution ───────────────────────────────────────────────

func (c *LivenClient) Run(pipeline *Pipeline) ([]LivenRecord, error) {
	return c.Query(pipeline.Build())
}

func (c *LivenClient) RunListen(pipeline *Pipeline) ([]LivenRecord, error) {
	return c.Query(pipeline.BuildListen())
}

func (c *LivenClient) RunUpdate(pipeline *Pipeline, value interface{}) ([]LivenRecord, error) {
	return c.Query(pipeline.BuildUpdate(value))
}

func (c *LivenClient) RunDelete(pipeline *Pipeline) ([]LivenRecord, error) {
	return c.Query(pipeline.BuildDelete())
}
