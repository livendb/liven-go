package liven

import (
	"fmt"
	"strings"
)

// ─── Query DSL constructors ───────────────────────────────────────────

func Insert(stream, key string, value interface{}) string {
	return fmt.Sprintf(`from("%s").insert("%s", %s)`, stream, key, jsonEncode(value))
}

func Upsert(stream, key string, value interface{}) string {
	return fmt.Sprintf(`from("%s").upsert("%s", %s)`, stream, key, jsonEncode(value))
}

func Update(stream, key string, value interface{}) string {
	return fmt.Sprintf(`from("%s").update("%s", %s)`, stream, key, jsonEncode(value))
}

func Delete(stream, key string) string {
	return fmt.Sprintf(`from("%s").delete("%s")`, stream, key)
}

func Clear(stream string) string {
	return fmt.Sprintf(`from("%s").empty()`, stream)
}

func Drop(stream string) string {
	return fmt.Sprintf(`from("%s").drop()`, stream)
}

func InsertBatch(stream string, batch [][2]interface{}) string {
	items := make([]string, len(batch))
	for i, p := range batch {
		items[i] = fmt.Sprintf(`("%s", %s)`, p[0], jsonEncode(p[1]))
	}
	return fmt.Sprintf(`from("%s").insert_batch([%s])`, stream, strings.Join(items, ", "))
}

func UpsertBatch(stream string, batch [][2]interface{}) string {
	items := make([]string, len(batch))
	for i, p := range batch {
		items[i] = fmt.Sprintf(`("%s", %s)`, p[0], jsonEncode(p[1]))
	}
	return fmt.Sprintf(`from("%s").upsert_batch([%s])`, stream, strings.Join(items, ", "))
}

func ListStreams() string { return "streams()" }
func Status() string      { return "status()" }

// ─── Pipeline builder ─────────────────────────────────────────────────

type Pipeline struct {
	stages []stage
}

type stage struct {
	kind string
	args map[string]interface{}
}

func NewPipeline(stream string) *Pipeline {
	return &Pipeline{
		stages: []stage{{kind: "From", args: map[string]interface{}{"stream_name": stream}}},
	}
}

func (p *Pipeline) Filter(f FilterExpr) *Pipeline {
	p.stages = append(p.stages, stage{kind: "Filter", args: map[string]interface{}{"expr": f}})
	return p
}

func (p *Pipeline) Get(key string) *Pipeline {
	p.stages = append(p.stages, stage{kind: "Get", args: map[string]interface{}{"key": key}})
	return p
}

func (p *Pipeline) Map(fields []string) *Pipeline {
	p.stages = append(p.stages, stage{kind: "Map", args: map[string]interface{}{"projections": fields}})
	return p
}

func (p *Pipeline) Window(durationMs uint64, strategy string) *Pipeline {
	p.stages = append(p.stages, stage{kind: "Window", args: map[string]interface{}{"duration_ms": durationMs, "strategy": strategy}})
	return p
}

func (p *Pipeline) Limit(count int) *Pipeline {
	p.stages = append(p.stages, stage{kind: "Limit", args: map[string]interface{}{"count": count}})
	return p
}

func (p *Pipeline) Sort(field string, descending bool) *Pipeline {
	p.stages = append(p.stages, stage{kind: "Sort", args: map[string]interface{}{"field": field, "descending": descending}})
	return p
}

func (p *Pipeline) Page(pageNum, pageSize int) *Pipeline {
	p.stages = append(p.stages, stage{kind: "Page", args: map[string]interface{}{"page_number": pageNum, "page_size": pageSize}})
	return p
}

func (p *Pipeline) PageCursor(cursor string, pageSize int) *Pipeline {
	p.stages = append(p.stages, stage{kind: "PageCursor", args: map[string]interface{}{"cursor": cursor, "page_size": pageSize}})
	return p
}

func (p *Pipeline) Count() *Pipeline {
	p.stages = append(p.stages, stage{kind: "Count", args: map[string]interface{}{}})
	return p
}

func (p *Pipeline) Group(field string, aggregations []string) *Pipeline {
	p.stages = append(p.stages, stage{kind: "Group", args: map[string]interface{}{"field": field, "aggregations": aggregations}})
	return p
}

func (p *Pipeline) Correlate(sourceStream, joinKey string, withinMs uint64) *Pipeline {
	p.stages = append(p.stages, stage{kind: "Correlate", args: map[string]interface{}{"source_stream": sourceStream, "join_key": joinKey, "within_ms": withinMs}})
	return p
}

func (p *Pipeline) Sequence(steps []FilterExpr, withinMs uint64) *Pipeline {
	p.stages = append(p.stages, stage{kind: "Sequence", args: map[string]interface{}{"steps": steps, "within_ms": withinMs}})
	return p
}

func (p *Pipeline) Chain(targetStream, joinKey string) *Pipeline {
	p.stages = append(p.stages, stage{kind: "Chain", args: map[string]interface{}{"target_stream": targetStream, "join_key": joinKey}})
	return p
}

func (p *Pipeline) Distinct(field string) *Pipeline {
	p.stages = append(p.stages, stage{kind: "Distinct", args: map[string]interface{}{"field": field}})
	return p
}

func (p *Pipeline) Enrich(sourceStream, joinKey string) *Pipeline {
	p.stages = append(p.stages, stage{kind: "Enrich", args: map[string]interface{}{"source_stream": sourceStream, "join_key": joinKey}})
	return p
}

func (p *Pipeline) VectorFilter(field string, queryVector []int8, threshold float64) *Pipeline {
	p.stages = append(p.stages, stage{kind: "VectorFilter", args: map[string]interface{}{"field": field, "query_vector": queryVector, "threshold": threshold}})
	return p
}

// ─── Build variants ───────────────────────────────────────────────────

func (p *Pipeline) Build() string {
	if len(p.stages) == 0 {
		return ""
	}
	parts := make([]string, len(p.stages))
	for i, s := range p.stages {
		parts[i] = stageToDSL(s)
	}
	return strings.Join(parts, " | ")
}

func (p *Pipeline) BuildListen() string {
	return p.Build() + " .listen()"
}

func (p *Pipeline) BuildUpdate(value interface{}) string {
	return fmt.Sprintf("%s | update(%s)", p.Build(), jsonEncode(value))
}

func (p *Pipeline) BuildDelete() string {
	return p.Build() + " | delete()"
}

// ─── DSL serialization ────────────────────────────────────────────────

func stageToDSL(s stage) string {
	switch s.kind {
	case "From":
		return fmt.Sprintf(`from("%s")`, s.args["stream_name"])
	case "Filter":
		return fmt.Sprintf("filter(%s)", filterExprToDSL(s.args["expr"].(FilterExpr)))
	case "VectorFilter":
		vec := s.args["query_vector"].([]int8)
		parts := make([]string, len(vec))
		for i, v := range vec {
			parts[i] = fmt.Sprintf("%d", v)
		}
		return fmt.Sprintf(`vector_filter("%s", [%s], %v)`, s.args["field"], strings.Join(parts, ", "), s.args["threshold"])
	case "Get":
		return fmt.Sprintf(`get("%s")`, s.args["key"])
	case "Map":
		fields := s.args["projections"].([]string)
		return fmt.Sprintf("map(%s)", strings.Join(fields, ", "))
	case "Window":
		return fmt.Sprintf("window(%v, %s)", s.args["duration_ms"], s.args["strategy"])
	case "Limit":
		return fmt.Sprintf("limit(%v)", s.args["count"])
	case "Count":
		return "count()"
	case "Sort":
		dir := "asc"
		if s.args["descending"].(bool) {
			dir = "desc"
		}
		return fmt.Sprintf("sort(%s %s)", s.args["field"], dir)
	case "Page":
		return fmt.Sprintf("page(%v, %v)", s.args["page_number"], s.args["page_size"])
	case "PageCursor":
		return fmt.Sprintf(`page_cursor("%s", %v)`, s.args["cursor"], s.args["page_size"])
	case "Group":
		aggs := s.args["aggregations"].([]string)
		return fmt.Sprintf("group(%s, %s)", s.args["field"], strings.Join(aggs, ", "))
	case "Correlate":
		return fmt.Sprintf(`correlate("%s", %s, %v)`, s.args["source_stream"], s.args["join_key"], s.args["within_ms"])
	case "Chain":
		return fmt.Sprintf(`chain("%s", %s)`, s.args["target_stream"], s.args["join_key"])
	case "Distinct":
		return fmt.Sprintf("distinct(%s)", s.args["field"])
	case "Enrich":
		return fmt.Sprintf(`enrich("%s", %s)`, s.args["source_stream"], s.args["join_key"])
	case "Sequence":
		steps := s.args["steps"].([]FilterExpr)
		parts := make([]string, len(steps))
		for i, f := range steps {
			parts[i] = filterExprToDSL(f)
		}
		return fmt.Sprintf("sequence([%s], %v)", strings.Join(parts, ", "), s.args["within_ms"])
	default:
		return fmt.Sprintf("%s()", s.kind)
	}
}

// ─── Filter builder ───────────────────────────────────────────────────

type FilterExpr struct {
	Kind     string      `msgpack:"kind"`
	Field    string      `msgpack:"field,omitempty"`
	Operator string      `msgpack:"operator,omitempty"`
	Value    interface{} `msgpack:"value,omitempty"`
	Left     *FilterExpr `msgpack:"left,omitempty"`
	Right    *FilterExpr `msgpack:"right,omitempty"`
	Expr     *FilterExpr `msgpack:"expr,omitempty"`
}

// FieldFilter is an intermediate builder returned by FilterField.
type FieldFilter struct {
	field string
}

func FilterField(name string) FieldFilter {
	return FieldFilter{field: name}
}

func (f FieldFilter) Eq(value interface{}) FilterExpr {
	return simpleFilter(f.field, "==", value)
}
func (f FieldFilter) Ne(value interface{}) FilterExpr {
	return simpleFilter(f.field, "!=", value)
}
func (f FieldFilter) Gt(value float64) FilterExpr {
	return simpleFilter(f.field, ">", value)
}
func (f FieldFilter) Lt(value float64) FilterExpr {
	return simpleFilter(f.field, "<", value)
}
func (f FieldFilter) Gte(value float64) FilterExpr {
	return simpleFilter(f.field, ">=", value)
}
func (f FieldFilter) Lte(value float64) FilterExpr {
	return simpleFilter(f.field, "<=", value)
}
func (f FieldFilter) Contains(value string) FilterExpr {
	return simpleFilter(f.field, "contains", value)
}
func (f FieldFilter) StartsWith(value string) FilterExpr {
	return simpleFilter(f.field, "startsWith", value)
}
func (f FieldFilter) EndsWith(value string) FilterExpr {
	return simpleFilter(f.field, "endsWith", value)
}
func (f FieldFilter) Between(low, high float64) FilterExpr {
	return simpleFilter(f.field, "between", []float64{low, high})
}
func (f FieldFilter) In(values []interface{}) FilterExpr {
	return simpleFilter(f.field, "in", values)
}

func simpleFilter(field, op string, value interface{}) FilterExpr {
	return FilterExpr{Kind: "Simple", Field: field, Operator: op, Value: value}
}

func FilterAnd(filters ...FilterExpr) FilterExpr {
	if len(filters) == 0 {
		panic("FilterAnd requires at least one filter")
	}
	expr := filters[0]
	for _, f := range filters[1:] {
		left := expr
		right := f
		expr = FilterExpr{Kind: "And", Left: &left, Right: &right}
	}
	return expr
}

func FilterOr(filters ...FilterExpr) FilterExpr {
	if len(filters) == 0 {
		panic("FilterOr requires at least one filter")
	}
	expr := filters[0]
	for _, f := range filters[1:] {
		left := expr
		right := f
		expr = FilterExpr{Kind: "Or", Left: &left, Right: &right}
	}
	return expr
}

func FilterNot(filter FilterExpr) FilterExpr {
	return FilterExpr{Kind: "Not", Expr: &filter}
}

func filterExprToDSL(expr FilterExpr) string {
	switch expr.Kind {
	case "Simple":
		return fmt.Sprintf("%s %s %s", expr.Field, expr.Operator, valueToDSL(expr.Value))
	case "And":
		return fmt.Sprintf("%s and %s", filterExprToDSL(*expr.Left), filterExprToDSL(*expr.Right))
	case "Or":
		return fmt.Sprintf("%s or %s", filterExprToDSL(*expr.Left), filterExprToDSL(*expr.Right))
	case "Not":
		return fmt.Sprintf("not(%s)", filterExprToDSL(*expr.Expr))
	}
	return ""
}

func valueToDSL(v interface{}) string {
	if v == nil {
		return "null"
	}
	switch x := v.(type) {
	case string:
		return fmt.Sprintf(`"%s"`, x)
	case bool:
		if x {
			return "true"
		}
		return "false"
	case int, int8, int16, int32, int64, uint, uint8, uint16, uint32, uint64, float32, float64:
		return fmt.Sprintf("%v", x)
	case []interface{}:
		parts := make([]string, len(x))
		for i, item := range x {
			parts[i] = valueToDSL(item)
		}
		return "[" + strings.Join(parts, ", ") + "]"
	case []float64:
		parts := make([]string, len(x))
		for i, item := range x {
			parts[i] = valueToDSL(item)
		}
		return "[" + strings.Join(parts, ", ") + "]"
	default:
		return jsonEncode(v)
	}
}
