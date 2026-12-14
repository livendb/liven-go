package liven

import (
	"testing"
)

func TestInsert(t *testing.T) {
	dsl := Insert("events", "e1", map[string]interface{}{"type": "click"})
	if dsl != `from("events").insert("e1", {"type":"click"})` {
		t.Fatalf("unexpected DSL: %s", dsl)
	}
}

func TestUpsert(t *testing.T) {
	dsl := Upsert("users", "u1", map[string]interface{}{"name": "Alice"})
	expected := `from("users").upsert("u1", {"name":"Alice"})`
	if dsl != expected {
		t.Fatalf("unexpected DSL: %s", dsl)
	}
}

func TestDelete(t *testing.T) {
	dsl := Delete("events", "e1")
	if dsl != `from("events").delete("e1")` {
		t.Fatalf("unexpected DSL: %s", dsl)
	}
}

func TestDrop(t *testing.T) {
	if got := Drop("events"); got != `drop("events")` {
		t.Fatalf("unexpected DSL: %s", got)
	}
}

func TestInsertBatch(t *testing.T) {
	dsl := InsertBatch("events", [][2]interface{}{
		{"e1", map[string]interface{}{"type": "click"}},
		{"e2", map[string]interface{}{"type": "view"}},
	})
	expected := `from("events").insert([["e1", {"type":"click"}], ["e2", {"type":"view"}]])`
	if dsl != expected {
		t.Fatalf("unexpected DSL: %s", dsl)
	}
}

func TestUpsertBatch(t *testing.T) {
	dsl := UpsertBatch("events", [][2]interface{}{{"e1", map[string]interface{}{"val": 1}}})
	expected := `from("events").upsert([["e1", {"val":1}]])`
	if dsl != expected {
		t.Fatalf("unexpected DSL: %s", dsl)
	}
}

func TestRemember(t *testing.T) {
	dsl := Remember("memories", MemoryInput{
		ID:        "m1",
		Text:      "prefers email",
		Embedding: []float32{0.12, -0.4},
	})
	expected := `from("memories").remember({"id":"m1","text":"prefers email","embedding":[0.12,-0.4]})`
	if dsl != expected {
		t.Fatalf("unexpected DSL: %s", dsl)
	}
}

func TestForget(t *testing.T) {
	if got := Forget("memories", "m1"); got != `from("memories").forget("m1")` {
		t.Fatalf("unexpected DSL: %s", got)
	}
}

func TestRecall(t *testing.T) {
	got := Recall("memories", []float32{0.12, -0.4}, 5)
	if got != `from("memories") | recall([0.12, -0.4], 5)` {
		t.Fatalf("unexpected DSL: %s", got)
	}
}

func TestExplainAndAdmin(t *testing.T) {
	if got := Explain(`from("events")`); got != `explain('from("events")')` {
		t.Fatalf("unexpected DSL: %s", got)
	}
	if got := Backup("nightly"); got != `backup("nightly")` {
		t.Fatalf("unexpected DSL: %s", got)
	}
	if got := ShredTenant("acme"); got != `shred_tenant("acme")` {
		t.Fatalf("unexpected DSL: %s", got)
	}
	if got := RotateTenantKey("acme"); got != `rotate_tenant_key("acme")` {
		t.Fatalf("unexpected DSL: %s", got)
	}
}

func TestListStreams(t *testing.T) {
	if ListStreams() != "streams()" {
		t.Fatal("unexpected streams DSL")
	}
}

func TestStatus(t *testing.T) {
	if Status() != "status()" {
		t.Fatal("unexpected status DSL")
	}
}

func TestPipelineBuild(t *testing.T) {
	dsl := NewPipeline("orders").
		Filter(FilterField("amount").Gte(100)).
		Filter(FilterField("status").Eq("completed")).
		Sort("amount", true).
		Limit(10).
		Build()

	if dsl != `from("orders") | filter(amount >= 100) | filter(status == "completed") | sort(amount, desc) | limit(10)` {
		t.Fatalf("unexpected pipeline: %s", dsl)
	}
}

func TestPipelineBuildListen(t *testing.T) {
	dsl := NewPipeline("alerts").
		Filter(FilterField("priority").Eq("critical")).
		BuildListen()
	if dsl != `from("alerts") | filter(priority == "critical") .listen()` {
		t.Fatalf("unexpected listen DSL: %s", dsl)
	}
}

func TestPipelineBuildUpdate(t *testing.T) {
	dsl := NewPipeline("events").
		Filter(FilterField("status").Eq("pending")).
		BuildUpdate(map[string]interface{}{"status": "done"})
	if dsl != `from("events") | filter(status == "pending") .update({"status":"done"})` {
		t.Fatalf("unexpected update DSL: %s", dsl)
	}
}

func TestPipelineBuildDelete(t *testing.T) {
	dsl := NewPipeline("events").
		Filter(FilterField("type").Eq("temp")).
		BuildDelete()
	if dsl != `from("events") | filter(type == "temp") .delete()` {
		t.Fatalf("unexpected delete DSL: %s", dsl)
	}
}

func TestFilterField(t *testing.T) {
	tests := []struct {
		name string
		expr FilterExpr
	}{
		{"eq", FilterField("status").Eq("active")},
		{"ne", FilterField("status").Ne("deleted")},
		{"gt", FilterField("amount").Gt(100)},
		{"lt", FilterField("amount").Lt(50)},
		{"gte", FilterField("amount").Gte(100)},
		{"lte", FilterField("amount").Lte(100)},
		{"contains", FilterField("name").Contains("alice")},
		{"startsWith", FilterField("name").StartsWith("al")},
		{"endsWith", FilterField("name").EndsWith("ice")},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if tt.expr.Kind != "Simple" {
				t.Fatalf("expected Simple kind, got %s", tt.expr.Kind)
			}
		})
	}
}

func TestFilterCompound(t *testing.T) {
	f := FilterAnd(
		FilterField("status").Eq("active"),
		FilterField("age").Gte(18),
	)
	if f.Kind != "And" {
		t.Fatalf("expected And, got %s", f.Kind)
	}
	if f.Left == nil || f.Right == nil {
		t.Fatal("expected left and right")
	}
}

func TestFilterOr(t *testing.T) {
	f := FilterOr(
		FilterField("role").Eq("admin"),
		FilterField("role").Eq("moderator"),
	)
	if f.Kind != "Or" {
		t.Fatalf("expected Or, got %s", f.Kind)
	}
}

func TestFilterNot(t *testing.T) {
	f := FilterNot(FilterField("status").Eq("deleted"))
	if f.Kind != "Not" {
		t.Fatalf("expected Not, got %s", f.Kind)
	}
	if f.Expr == nil {
		t.Fatal("expected inner expr")
	}
}

func TestNormalizeDataValue(t *testing.T) {
	tests := []struct {
		name     string
		input    interface{}
		expected string
	}{
		{"null string", "Null", "Null"},
		{"nil", nil, "Null"},
		{"int", map[string]interface{}{"Int": int64(42)}, "Int"},
		{"string", map[string]interface{}{"String": "hello"}, "String"},
		{"bool", map[string]interface{}{"Bool": true}, "Bool"},
		{"float", map[string]interface{}{"Float": float64(3.14)}, "Float"},
		{"object", map[string]interface{}{
			"Object": map[string]interface{}{
				"name": map[string]interface{}{"String": "Alice"},
			},
		}, "Object"},
		{"array", map[string]interface{}{
			"Array": []interface{}{
				map[string]interface{}{"Int": int64(1)},
				map[string]interface{}{"Int": int64(2)},
			},
		}, "Array"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			dv := normalizeDataValue(tt.input)
			if dv.Type != tt.expected {
				t.Fatalf("expected type %s, got %s", tt.expected, dv.Type)
			}
		})
	}
}

func TestNormalizeRecord(t *testing.T) {
	raw := []interface{}{uint64(1), int64(1000), uint8(0), uint8(0), "events", "e1", map[string]interface{}{"String": "hello"}}
	r := normalizeRecord(raw)
	if r.SequenceID != 1 || r.StreamName != "events" || r.Key != "e1" {
		t.Fatalf("unexpected record: %+v", r)
	}
	if r.Value.Type != "String" || r.Value.Value != "hello" {
		t.Fatalf("unexpected value: %+v", r.Value)
	}
}

func TestPipelineStages(t *testing.T) {
	p := NewPipeline("test")

	p.Get("k1")
	if !stringsContains(p.Build(), `get("k1")`) {
		t.Fatal("Get not in pipeline")
	}

	p = NewPipeline("test")
	p.Map([]string{"name", "age"})
	if !stringsContains(p.Build(), "map(name, age)") {
		t.Fatal("Map not in pipeline")
	}

	p = NewPipeline("test")
	p.Count()
	if !stringsContains(p.Build(), "count()") {
		t.Fatal("Count not in pipeline")
	}

	p = NewPipeline("test")
	p.Limit(10)
	if !stringsContains(p.Build(), "limit(10)") {
		t.Fatal("Limit not in pipeline")
	}

	p = NewPipeline("test")
	p.Page(1, 25)
	if !stringsContains(p.Build(), "page(1, 25)") {
		t.Fatal("Page not in pipeline")
	}

	p = NewPipeline("test")
	p.PageCursor("abc", 25)
	if !stringsContains(p.Build(), `page(cursor("abc"), 25)`) {
		t.Fatal("PageCursor not in pipeline")
	}

	p = NewPipeline("test")
	p.Group("type", []string{"count", "sum(val)"})
	if !stringsContains(p.Build(), `group(type, count(), sum(val))`) {
		t.Fatal("Group not in pipeline")
	}

	p = NewPipeline("test")
	p.VectorFilter("embedding", []int8{1, 0, -1}, 0.75)
	if !stringsContains(p.Build(), `vector_filter(embedding, [1, 0, -1], 0.75)`) {
		t.Fatal("VectorFilter not in pipeline")
	}

	p = NewPipeline("test")
	p.VectorSearch("embedding", []int8{1, 0, -1}, 3)
	if !stringsContains(p.Build(), `vector_search(embedding, [1, 0, -1], 3)`) {
		t.Fatal("VectorSearch not in pipeline")
	}

	p = NewPipeline("memories")
	p.Recall([]float32{0.12, -0.4}, 5)
	if !stringsContains(p.Build(), `recall([0.12, -0.4], 5)`) {
		t.Fatal("Recall not in pipeline")
	}

	p = NewPipeline("memories")
	p.History()
	if p.Build() != `from("memories") | history()` {
		t.Fatalf("History not in pipeline: %s", p.Build())
	}

	p = NewPipeline("events")
	p.Correlate("sessions", "user_id", 5000)
	p.Sequence([]FilterExpr{FilterField("type").Eq("login"), FilterField("type").Eq("purchase")}, 60000)
	if !stringsContains(p.Build(), `correlate("sessions", "user_id", within: 5000)`) {
		t.Fatal("Correlate not in pipeline")
	}
	if !stringsContains(p.Build(), `sequence(type == "login", then: type == "purchase", within: 60000)`) {
		t.Fatal("Sequence not in pipeline")
	}

	p = NewPipeline("test")
	p.Distinct("user_id")
	if !stringsContains(p.Build(), "distinct(user_id)") {
		t.Fatal("Distinct not in pipeline")
	}
}

func stringsContains(s, substr string) bool {
	return len(s) >= len(substr) && containsStr(s, substr)
}

func containsStr(s, substr string) bool {
	for i := 0; i <= len(s)-len(substr); i++ {
		if s[i:i+len(substr)] == substr {
			return true
		}
	}
	return false
}
