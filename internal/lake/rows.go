package lake

import (
	"context"
	"fmt"
	"slices"

	"github.com/apache/iceberg-go/catalog/rest"
	"github.com/apache/iceberg-go/table"
)

// Rows reads the given columns of every row of a table as strings; a null
// is "". It fails if a column is missing.
func Rows(ctx context.Context, cat *rest.Catalog, name string, cols []string) ([]map[string]string, error) {
	tbl, err := Load(ctx, cat, name)
	if noTable(err) {
		return nil, ErrNoTable
	}
	if err != nil {
		return nil, err
	}
	for _, c := range cols {
		if _, ok := tbl.Schema().FindFieldByName(c); !ok {
			return nil, fmt.Errorf("%s has no column %s", name, c)
		}
	}
	if tbl.CurrentSnapshot() == nil {
		return nil, nil
	}
	at, err := tbl.Scan(table.WithSelectedFields(cols...)).ToArrowTable(ctx)
	if err != nil {
		return nil, fmt.Errorf("scan %s: %w", name, err)
	}
	defer at.Release()
	out := make([]map[string]string, at.NumRows())
	for i := range out {
		out[i] = make(map[string]string, len(cols))
	}
	for _, c := range cols {
		col := at.Column(at.Schema().FieldIndices(c)[0])
		row := 0
		for _, chunk := range col.Data().Chunks() {
			for i := 0; i < chunk.Len(); i++ {
				if !chunk.IsNull(i) {
					out[row][c] = chunk.ValueStr(i)
				}
				row++
			}
		}
	}
	return out, nil
}

// Diff counts the keys whose rows differ between want (the source table)
// and got (the folded changelog) in any of cols, and names a few.
func Diff(want, got map[string]map[string]string, cols []string) (int, []string) {
	var keys []string
	for k := range want {
		keys = append(keys, k)
	}
	for k := range got {
		if _, ok := want[k]; !ok {
			keys = append(keys, k)
		}
	}
	slices.Sort(keys)
	n := 0
	var sample []string
	for _, k := range keys {
		w, inWant := want[k]
		g, inGot := got[k]
		why := ""
		switch {
		case !inGot:
			why = "missing"
		case !inWant:
			why = "deleted in the source, still in the table"
		default:
			for _, c := range cols {
				if w[c] != g[c] {
					why = fmt.Sprintf("%s is %q, want %q", c, g[c], w[c])
					break
				}
			}
		}
		if why != "" {
			n++
			if len(sample) < 5 {
				sample = append(sample, k+": "+why)
			}
		}
	}
	return n, sample
}
