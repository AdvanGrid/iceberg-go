package cases

import (
	"context"
	"slices"
	"testing"

	"github.com/AdvanGrid/iceberg-go/advangrid/lane"
	"github.com/apache/iceberg-go"
	"github.com/apache/iceberg-go/catalog"
	"github.com/apache/iceberg-go/table"
	"github.com/stretchr/testify/require"
)

// TestOverwriteRewritesOnlyTheMatchingBucket overwrites one key of one day in
// a table partitioned by day and key bucket. One append writes the files of
// every bucket into one manifest, and their key bounds all span the key. Only
// the matching bucket's file may be replaced, and iceberg-go, DuckDB and Spark
// must read the overwritten row once.
func TestOverwriteRewritesOnlyTheMatchingBucket(t *testing.T) {
	ctx := context.Background()
	lk := lane.Open(t)
	spec := iceberg.NewPartitionSpec(
		iceberg.PartitionField{SourceIDs: []int{3}, FieldID: 1000, Name: "t_day", Transform: iceberg.DayTransform{}},
		iceberg.PartitionField{SourceIDs: []int{1}, FieldID: 1001, Name: "k_bucket", Transform: iceberg.BucketTransform{NumBuckets: 4}},
	)
	tbl := lk.CreateTable(t, lane.Schema, catalog.WithPartitionSpec(&spec))
	model := lane.Model{}

	from, to := lane.Day(0)
	rows := lane.NewGen(3536).Rows(400, from, to)
	rdr := lane.Reader(rows, 4096)
	tbl, err := tbl.Append(ctx, rdr, nil)
	rdr.Release()
	require.NoError(t, err)
	model.Put(rows)
	before, err := lane.LiveDataFiles(ctx, tbl)
	require.NoError(t, err)
	require.Len(t, before, 4)

	changed := rows[200]
	changed.V++
	rdr = lane.Reader([]lane.Row{changed}, 1)
	tbl, err = tbl.Overwrite(ctx, rdr, nil, table.WithOverwriteFilter(
		iceberg.NewAnd(iceberg.EqualTo(iceberg.Reference("k"), changed.K), dayFilter(0))))
	rdr.Release()
	require.NoError(t, err)
	model.Put([]lane.Row{changed})

	after, err := lane.LiveDataFiles(ctx, tbl)
	require.NoError(t, err)
	kept := slices.DeleteFunc(slices.Clone(before), func(path string) bool { return !slices.Contains(after, path) })
	require.Len(t, kept, 3, "the files of the other buckets hold no matching row")
	lk.RequireChecksum(t, tbl, 0, model.Checksum())
}
