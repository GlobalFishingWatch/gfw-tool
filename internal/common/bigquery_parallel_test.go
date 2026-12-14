package common

import (
	"reflect"
	"testing"

	"cloud.google.com/go/bigquery"
)

func testSchema() bigquery.Schema {
	return bigquery.Schema{
		{Name: "id", Type: bigquery.StringFieldType},
		{Name: "tags", Type: bigquery.StringFieldType, Repeated: true},
		{Name: "single", Type: bigquery.RecordFieldType, Schema: bigquery.Schema{
			{Name: "a", Type: bigquery.StringFieldType},
			{Name: "b", Type: bigquery.IntegerFieldType},
		}},
		{Name: "list", Type: bigquery.RecordFieldType, Repeated: true, Schema: bigquery.Schema{
			{Name: "name", Type: bigquery.StringFieldType},
			{Name: "years", Type: bigquery.IntegerFieldType, Repeated: true},
			{Name: "inner", Type: bigquery.RecordFieldType, Repeated: true, Schema: bigquery.Schema{
				{Name: "v", Type: bigquery.FloatFieldType},
			}},
		}},
		{Name: "missing", Type: bigquery.RecordFieldType, Repeated: true, Schema: bigquery.Schema{
			{Name: "x", Type: bigquery.StringFieldType},
		}},
	}
}

func testRows() [][]bigquery.Value {
	return [][]bigquery.Value{
		{
			"r1",
			[]bigquery.Value{"t1", "t2"},
			[]bigquery.Value{"hello", int64(7)},
			[]bigquery.Value{
				[]bigquery.Value{"n1", []bigquery.Value{int64(2020), int64(2021)}, []bigquery.Value{
					[]bigquery.Value{1.5}, []bigquery.Value{2.5},
				}},
				[]bigquery.Value{"n2", []bigquery.Value{}, []bigquery.Value{}},
			},
			nil,
		},
		{
			"r2", nil, nil,
			[]bigquery.Value{},
			[]bigquery.Value{},
		},
	}
}

// The cached mapper must produce exactly what the original per-row toMapJson produced.
func TestSchemaMapperMatchesToMapJson(t *testing.T) {
	schema := testSchema()
	mapper := newSchemaMapper(schema)
	for i, row := range testRows() {
		want := toMapJson(row, schema)
		got := mapper.toMap(row)
		if !reflect.DeepEqual(want, got) {
			t.Fatalf("row %d differs:\nwant %#v\ngot  %#v", i, want, got)
		}
	}
}

func TestSplitRowRanges(t *testing.T) {
	cases := []struct{ total, chunk uint64 }{{0, 10}, {1, 10}, {10, 10}, {11, 10}, {95, 20}, {5, 0}}
	for _, c := range cases {
		ranges := splitRowRanges(c.total, c.chunk)
		var next, sum uint64
		for _, r := range ranges {
			if r.start != next {
				t.Fatalf("total=%d chunk=%d: gap/overlap at %d (expected %d)", c.total, c.chunk, r.start, next)
			}
			if c.chunk > 0 && r.count > c.chunk {
				t.Fatalf("range bigger than chunk: %+v", r)
			}
			if r.count == 0 {
				t.Fatalf("empty range: %+v", r)
			}
			next += r.count
			sum += r.count
		}
		if sum != c.total {
			t.Fatalf("total=%d chunk=%d: covered %d rows", c.total, c.chunk, sum)
		}
	}
}

func BenchmarkToMapJson(b *testing.B) {
	schema := testSchema()
	row := testRows()[0]
	b.Run("original", func(b *testing.B) {
		for i := 0; i < b.N; i++ {
			toMapJson(row, schema)
		}
	})
	b.Run("cached", func(b *testing.B) {
		m := newSchemaMapper(schema)
		for i := 0; i < b.N; i++ {
			m.toMap(row)
		}
	})
}
