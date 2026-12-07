package qdb

import (
	"cmp"
	"fmt"
	"slices"
	"testing"
	"time"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"pgregory.net/rapid"
)

func TestReaderOptionsCanCreateNew(t *testing.T) {
	a := assert.New(t)

	opts := NewReaderOptions()
	a.Empty(opts.tables)
	a.Empty(opts.columns)
	a.True(opts.rangeStart.IsZero())
	a.True(opts.rangeEnd.IsZero())
}

func TestReaderOptionsCanSetProperties(t *testing.T) {
	a := assert.New(t)

	tables := []string{"tbl1", "tbl2"}
	columns := []string{"col1", "col2"}
	start := time.Unix(0, 0)
	end := time.Unix(10, 0)

	opts := NewReaderOptions().WithTables(tables).WithColumns(columns).WithTimeRange(start, end)

	a.Equal(tables, opts.tables)
	a.Equal(columns, opts.columns)
	a.Equal(start, opts.rangeStart)
	a.Equal(end, opts.rangeEnd)
}

func TestReaderReturnsErrorOnInvalidRange(t *testing.T) {
	handle := newTestHandle(t)

	WithGCAndHandle(t, handle, "TestReaderReturnsErrorOnInvalidRange", func() {
		assert := assert.New(t)

		// Error when no range provided
		opts := NewReaderOptions().WithTables([]string{"table1"})
		_, err := NewReader(handle, opts)
		assert.Error(err)

		// Error when range end precedes start
		opts = opts.WithTimeRange(time.Unix(10, 0), time.Unix(5, 0))
		_, err = NewReader(handle, opts)
		assert.Error(err)

		// Error when start is zero but end is non-zero
		opts = opts.WithTimeRange(time.Time{}, time.Unix(5, 0))
		_, err = NewReader(handle, opts)
		assert.Error(err)

		// Error when start is non-zero but end is zero
		opts = opts.WithTimeRange(time.Unix(5, 0), time.Time{})
		_, err = NewReader(handle, opts)
		assert.Error(err)
	})
}

func TestReaderCanOpenWithValidOptions(t *testing.T) {
	handle := newTestHandle(t)

	WithGCAndHandle(t, handle, "TestReaderCanOpenWithValidOptions", func() {
		assert := assert.New(t)
		require := require.New(t)

		// Use all the column types we have
		columnInfos := generateColumnInfosOfAllTypes()

		// Ensure a certain table exists
		table, err := createTableOfColumnInfosAndDefaultShardSize(handle, columnInfos)
		require.NoError(err)

		// Collect column names for reader
		var columnNames []string
		for _, info := range columnInfos {
			columnNames = append(columnNames, info.Name())
		}

		// Reader should open with valid options: all columns and full time range
		opts := NewReaderOptions().
			WithTables([]string{table.Name()}).
			WithColumns(columnNames)

		reader, err := NewReader(handle, opts)
		assert.NoError(err)
		defer reader.Close()
	})
}

func TestReaderCanReadDataFromTables(t *testing.T) {
	rapid.Check(t, func(rt *rapid.T) {
		handle := newTestHandle(rt)
		// Cleanup handled automatically by newTestHandle()

		WithGCAndHandle(rt, handle, "TestReaderCanReadDataFromTables", func() {
			tables := genPopulatedTables(rt, handle)

			pushWriterTables(t, handle, tables)

			names := writerTableNames(tables)

			opts := NewReaderOptions().WithTables(names)
			reader, err := NewReader(handle, opts)
			require.NoError(rt, err)
			defer reader.Close()

			data, err := reader.FetchAll()
			require.NoError(rt, err)

			assertWriterTablesEqualReaderChunks(rt, tables, names, data)
		})
	})
}

// TestReaderMergeReaderChunksPanics demonstrates that mergeReaderChunks panics
// when given valid input.
func TestReaderMergeReaderChunks(t *testing.T) {
	rapid.Check(t, func(rt *rapid.T) {
		WithGC(rt, "TestReaderMergeReaderChunks", func() {
			xs := genReaderChunks(rt)
			ret, err := mergeReaderChunks(xs)

			assert.NoError(rt, err)

			assertReaderChunksEqualChunk(rt, xs, ret)
		})
	})
}

func TestReaderMergeReaderChunksKeepsFirstChunk(t *testing.T) {
	cols := []ReaderColumn{{columnName: "a", columnType: TsColumnInt64}, {columnName: "b", columnType: TsColumnString}}
	idx := []time.Time{time.Unix(1, 0), time.Unix(2, 0)}

	first, err := NewReaderChunk(cols, idx, []ColumnData{ptrInt64(1, 2), ptrString("x", "y")})
	require.NoError(t, err)
	second, err := NewReaderChunk(cols, idx, []ColumnData{ptrInt64(3, 4), ptrString("z", "w")})
	require.NoError(t, err)

	merged, err := mergeReaderChunks([]ReaderChunk{first, second})
	require.NoError(t, err)

	assert.Equal(t, 4, merged.RowCount())
	for i, col := range merged.data {
		assert.Equal(t, 4, col.Length(), "column %d", i)
	}
	assert.Equal(t, 2, first.data[0].Length(), "first chunk is left intact")
}

func ptrInt64(xs ...int64) *ColumnDataInt64 {
	v := NewColumnDataInt64(xs)

	return &v
}

func ptrString(xs ...string) *ColumnDataString {
	v := NewColumnDataString(xs)

	return &v
}

// collectChunks drains a Chunks sequence, failing on any error step.
func collectChunks(t testHelper, r *Reader) []ReaderChunk {
	t.Helper()

	var chunks []ReaderChunk
	for chunk, err := range r.Chunks() {
		require.NoError(t, err)
		chunks = append(chunks, chunk)
	}

	return chunks
}

func TestReaderChunksEqualsPushedTables(t *testing.T) {
	rapid.Check(t, func(rt *rapid.T) {
		handle := newTestHandle(rt)

		WithGCAndHandle(rt, handle, "TestReaderChunksEqualsPushedTables", func() {
			tables := genPopulatedTables(rt, handle)
			pushWriterTables(t, handle, tables)
			names := writerTableNames(tables)
			batchSize := rapid.IntRange(1, 16).Draw(rt, "batchSize")

			reader, err := NewReader(handle, NewReaderOptions().WithTables(names).WithBatchSize(batchSize))
			require.NoError(rt, err)
			defer reader.Close()

			chunks := collectChunks(rt, &reader)
			for _, chunk := range chunks {
				assert.LessOrEqual(rt, chunk.RowCount(), batchSize)
			}

			merged, err := mergeReaderChunks(chunks)
			require.NoError(rt, err)
			assertWriterTablesEqualReaderChunks(rt, tables, names, merged)
		})
	})
}

func TestReaderChunksEmptyTableYieldsNothing(t *testing.T) {
	handle := newTestHandle(t)

	tbl, err := createTableOfWriterColumnsAndDefaultShardSize(handle, generateWriterColumnsOfAllTypes())
	require.NoError(t, err)

	reader, err := NewReader(handle, NewReaderDefaultOptions([]string{tbl.alias}))
	require.NoError(t, err)
	defer reader.Close()

	assert.Empty(t, collectChunks(t, &reader))
}

func TestReaderChunksSecondSequenceFails(t *testing.T) {
	handle := newTestHandle(t)

	tbl, err := createTableOfWriterColumnsAndDefaultShardSize(handle, generateWriterColumnsOfAllTypes())
	require.NoError(t, err)

	reader, err := NewReader(handle, NewReaderDefaultOptions([]string{tbl.alias}))
	require.NoError(t, err)
	defer reader.Close()

	collectChunks(t, &reader)

	steps := 0
	for _, err := range reader.Chunks() {
		steps++
		assert.ErrorIs(t, err, ErrInvalidIterator)
	}
	assert.Equal(t, 1, steps, "second sequence yields exactly one error step")

	assert.False(t, reader.Next())
	assert.ErrorIs(t, reader.Err(), ErrInvalidIterator)
}

func TestReaderNextThenChunksFails(t *testing.T) {
	handle := newTestHandle(t)

	tbl, err := createTableOfWriterColumnsAndDefaultShardSize(handle, generateWriterColumnsOfAllTypes())
	require.NoError(t, err)

	reader, err := NewReader(handle, NewReaderDefaultOptions([]string{tbl.alias}))
	require.NoError(t, err)
	defer reader.Close()

	assert.False(t, reader.Next())
	require.NoError(t, reader.Err())

	for _, err := range reader.Chunks() {
		assert.ErrorIs(t, err, ErrInvalidIterator)
	}
}

func TestReaderChunksBreakThenClose(t *testing.T) {
	rapid.Check(t, func(rt *rapid.T) {
		handle := newTestHandle(rt)

		WithGCAndHandle(rt, handle, "TestReaderChunksBreakThenClose", func() {
			tables := genPopulatedTables(rt, handle)
			pushWriterTables(t, handle, tables)

			reader, err := NewReader(handle, NewReaderOptions().WithTables(writerTableNames(tables)).WithBatchSize(1))
			require.NoError(rt, err)

			for chunk, err := range reader.Chunks() {
				require.NoError(rt, err)
				assert.Equal(rt, 1, chunk.RowCount())

				break
			}

			reader.Close()
			reader.Close()
		})
	})
}

// filterRow holds one row of a filter test: its timestamp in nanoseconds and
// its "v" value.
type filterRow struct {
	ns int64
	v  int64
}

// filterTestColumns returns the one column of every filter test table, "v",
// which the clauses compare.
func filterTestColumns() []WriterColumn {
	return []WriterColumn{{ColumnName: "v", ColumnType: TsColumnInt64}}
}

// newFilterTable creates an empty filter test table and removes it when the
// test ends.
func newFilterTable(t testHelper, handle HandleType) string {
	tbl, err := createTableOfWriterColumnsAndDefaultShardSize(handle, filterTestColumns())
	require.NoError(t, err)
	t.Cleanup(func() { assert.NoError(t, tbl.Remove()) })

	return tbl.alias
}

// newFilterWriterTable returns rows to push into table name, with one row per
// second from the epoch.
func newFilterWriterTable(t testHelper, name string, values []int64) (WriterTable, []filterRow) {
	idx := generateIndex(len(values), time.Unix(0, 0).UTC(), time.Second)
	rows := make([]filterRow, len(values))
	for i, v := range values {
		rows[i] = filterRow{ns: idx[i].UnixNano(), v: v}
	}

	wt, err := NewWriterTable(name, filterTestColumns())
	require.NoError(t, err)
	require.NoError(t, wt.SetIndex(idx))
	vd := NewColumnDataInt64(values)
	require.NoError(t, wt.SetDatas([]ColumnData{&vd}))

	return wt, rows
}

// drawnFilterValue is a drawn "v" value and whether the test drew it to match
// the clause.
type drawnFilterValue struct {
	v       int64
	matches bool
}

// drawFilterValues draws "v" values on both sides of threshold, in a drawn
// order. At least one value lies above it. A table without a matching row
// yields no chunk or record. The rows grouped by table would then have no key
// for that table, while the expected rows have one.
func drawFilterValues(rt *rapid.T, threshold int64, label string) []drawnFilterValue {
	// The bounds only keep each run small.
	above := rapid.SliceOfN(rapid.Int64Range(threshold+1, threshold+1000), 1, 16).Draw(rt, label+"/above")
	below := rapid.SliceOfN(rapid.Int64Range(threshold-1000, threshold), 0, 16).Draw(rt, label+"/below")

	drawn := make([]drawnFilterValue, 0, len(above)+len(below))
	for _, v := range above {
		drawn = append(drawn, drawnFilterValue{v: v, matches: true})
	}
	for _, v := range below {
		drawn = append(drawn, drawnFilterValue{v: v, matches: false})
	}

	return rapid.Permutation(drawn).Draw(rt, label+"/order")
}

// drawnValues returns the "v" values of drawn, in order.
func drawnValues(drawn []drawnFilterValue) []int64 {
	values := make([]int64, len(drawn))
	for i, d := range drawn {
		values[i] = d.v
	}

	return values
}

// drawnMatchingRows returns the rows whose value was drawn to match the
// clause, where rows[i] holds drawn[i].
func drawnMatchingRows(drawn []drawnFilterValue, rows []filterRow) []filterRow {
	var matching []filterRow
	for i, d := range drawn {
		if d.matches {
			matching = append(matching, rows[i])
		}
	}

	return matching
}

// columnOffset returns the offset of the chunk column named name.
func columnOffset(t testHelper, rc ReaderChunk, name string) int {
	i := slices.IndexFunc(rc.columnInfoByOffset, func(c ReaderColumn) bool { return c.Name() == name })
	require.GreaterOrEqual(t, i, 0, "chunk has no column %q", name)

	return i
}

// sortFilterRows orders rows by timestamp, because the reader promises no row
// order.
func sortFilterRows(rows map[string][]filterRow) map[string][]filterRow {
	for _, rs := range rows {
		slices.SortFunc(rs, func(a, b filterRow) int { return cmp.Compare(a.ns, b.ns) })
	}

	return rows
}

// chunkRowsByTable groups the rows of chunks by their "$table" value.
func chunkRowsByTable(t testHelper, chunks []ReaderChunk) map[string][]filterRow {
	rc, err := mergeReaderChunks(chunks)
	require.NoError(t, err)
	// Merging no chunks gives a chunk without columns to look up.
	if rc.RowCount() == 0 {
		return map[string][]filterRow{}
	}

	// The filter tests read without WithColumns, and such a reader puts
	// "$table" in every chunk.
	tables, err := GetColumnDataString(rc.data[columnOffset(t, rc, "$table")])
	require.NoError(t, err)
	values, err := GetColumnDataInt64(rc.data[columnOffset(t, rc, "v")])
	require.NoError(t, err)

	out := map[string][]filterRow{}
	for i, ts := range rc.idx {
		out[tables[i]] = append(out[tables[i]], filterRow{ns: ts.UnixNano(), v: values[i]})
	}

	return sortFilterRows(out)
}

// arrowColumnOffset returns the offset of the column of rec named name.
func arrowColumnOffset(t testHelper, rec arrow.RecordBatch, name string) int {
	i := rec.Schema().FieldIndices(name)
	require.Len(t, i, 1, "record has no column %q", name)

	return i[0]
}

// arrowRowsByTable groups the rows of recs by their "$table" value.
func arrowRowsByTable(t testHelper, recs []arrow.RecordBatch) map[string][]filterRow {
	out := map[string][]filterRow{}
	for _, rec := range recs {
		tables, ok := rec.Column(arrowColumnOffset(t, rec, "$table")).(*array.String)
		require.True(t, ok)
		stamps, ok := rec.Column(arrowColumnOffset(t, rec, "$timestamp")).(*array.Timestamp)
		require.True(t, ok)
		values, ok := rec.Column(arrowColumnOffset(t, rec, "v")).(*array.Int64)
		require.True(t, ok)
		for i := range int(rec.NumRows()) {
			name := tables.Value(i)
			// "$timestamp" holds nanoseconds, the unit of filterRow.ns.
			out[name] = append(out[name], filterRow{ns: int64(stamps.Value(i)), v: values.Value(i)})
		}
	}

	return sortFilterRows(out)
}

func TestReaderFilterReturnsMatchingRows(t *testing.T) {
	rapid.Check(t, func(rt *rapid.T) {
		// The test draws rows that match the clause and rows that do not, in
		// two tables, and checks that both outputs of one filtered reader
		// return the matching rows of each table and no others.
		//
		// 1. We draw a threshold and the values of two tables. Each table
		//    gets at least one value above the threshold, and any number at
		//    or below it, in a drawn order.
		// 2. We create and push both tables. The rows whose values were drawn
		//    above the threshold are the expected rows.
		// 3. We read both tables through Chunks with the clause and compare
		//    the rows of each table with its expected rows. Two tables show
		//    that the clause reaches every table and not only the first.
		// 4. We read them again through Arrow and compare the same way.

		handle := newTestHandle(rt)

		// 1. draw values on both sides
		// The bounds only keep the drawn values small.
		threshold := rapid.Int64Range(-1000, 1000).Draw(rt, "threshold")
		firstDrawn := drawFilterValues(rt, threshold, "first")
		secondDrawn := drawFilterValues(rt, threshold, "second")

		// 2. create and push the tables
		first, firstRows := newFilterWriterTable(rt, newFilterTable(rt, handle), drawnValues(firstDrawn))
		second, secondRows := newFilterWriterTable(rt, newFilterTable(rt, handle), drawnValues(secondDrawn))
		expected := map[string][]filterRow{
			first.GetName():  drawnMatchingRows(firstDrawn, firstRows),
			second.GetName(): drawnMatchingRows(secondDrawn, secondRows),
		}
		pushWriterTables(rt, handle, []WriterTable{first, second})
		options := NewReaderOptions().
			WithTables([]string{first.GetName(), second.GetName()}).
			WithFilter(fmt.Sprintf("WHERE v > %d", threshold))

		// 3. read through Chunks
		chunkReader, err := NewReader(handle, options)
		require.NoError(rt, err)
		defer chunkReader.Close()
		assert.Equal(rt, expected, chunkRowsByTable(rt, collectChunks(rt, &chunkReader)))

		// 4. read through Arrow
		arrowReader, err := NewReader(handle, options)
		require.NoError(rt, err)
		defer arrowReader.Close()
		recs := collectArrow(rt, &arrowReader)
		defer releaseRecords(recs)
		assert.Equal(rt, expected, arrowRowsByTable(rt, recs))
	})
}

func TestReaderEmptyFilterReadsAllRows(t *testing.T) {
	handle := newTestHandle(t)
	wt, rows := newFilterWriterTable(t, newFilterTable(t, handle), []int64{-5, 0, 7})
	pushWriterTables(t, handle, []WriterTable{wt})

	reader, err := NewReader(handle, NewReaderDefaultOptions([]string{wt.GetName()}).WithFilter(""))
	require.NoError(t, err)
	defer reader.Close()

	assert.Equal(t, map[string][]filterRow{wt.GetName(): rows}, chunkRowsByTable(t, collectChunks(t, &reader)))
}

func TestReaderInvalidFilterIsInvalidQuery(t *testing.T) {
	handle := newTestHandle(t)

	cases := []struct {
		name   string
		filter string
	}{
		{"missing_where_keyword", "v > 1"},
		{"trailing_text_after_condition", "WHERE v > 1 junk"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			name := newFilterTable(t, handle)

			_, err := NewReader(handle, NewReaderDefaultOptions([]string{name}).WithFilter(tc.filter))
			assert.ErrorIs(t, err, ErrInvalidQuery)
		})
	}
}
