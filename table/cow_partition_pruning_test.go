// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

package table_test

import (
	"context"
	"path/filepath"
	"slices"
	"testing"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/iceberg-go"
	iceio "github.com/apache/iceberg-go/io"
	"github.com/apache/iceberg-go/table"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestCopyOnWriteRewritesOnlyFilesOfMatchingPartitions checks that a
// copy-on-write overwrite leaves the files of other partitions alone, even
// when their column bounds span the filter. One append writes one file per
// bucket into a single manifest, so only the per-file partition value can
// tell the files apart.
func TestCopyOnWriteRewritesOnlyFilesOfMatchingPartitions(t *testing.T) {
	ctx := context.Background()
	tbl := newBucketedTestTable(t, 4)
	arrowSchema := arrow.NewSchema([]arrow.Field{{Name: "id", Type: arrow.PrimitiveTypes.Int64, Nullable: false}}, nil)
	b := array.NewRecordBuilder(memory.DefaultAllocator, arrowSchema)
	defer b.Release()
	for id := range int64(1000) {
		b.Field(0).(*array.Int64Builder).Append(id)
	}
	rec := b.NewRecordBatch()
	defer rec.Release()
	rdr, err := array.NewRecordReader(arrowSchema, []arrow.RecordBatch{rec})
	require.NoError(t, err)
	defer rdr.Release()
	tbl, err = tbl.Append(ctx, rdr, nil)
	require.NoError(t, err)
	before := liveFilePaths(t, tbl)
	require.Len(t, before, 4)

	tbl, err = tbl.Delete(ctx, iceberg.EqualTo(iceberg.Reference("id"), int64(500)), nil)
	require.NoError(t, err)

	kept := 0
	for _, path := range liveFilePaths(t, tbl) {
		if slices.Contains(before, path) {
			kept++
		}
	}
	assert.Equal(t, 3, kept, "files of the three other buckets hold no matching row")
	assert.Len(t, idsInTable(t, tbl), 999)
}

func newBucketedTestTable(t *testing.T, buckets int) *table.Table {
	t.Helper()

	location := filepath.ToSlash(t.TempDir())
	schema := iceberg.NewSchema(0, iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int64, Required: true})
	spec := iceberg.NewPartitionSpec(iceberg.PartitionField{
		SourceIDs: []int{1}, FieldID: 1000, Name: "id_bucket", Transform: iceberg.BucketTransform{NumBuckets: buckets},
	})
	meta, err := table.NewMetadata(schema, &spec, table.UnsortedSortOrder, location,
		iceberg.Properties{table.PropertyFormatVersion: "2"})
	require.NoError(t, err)
	metaLoc := location + "/metadata/v1.metadata.json"
	fsF := func(context.Context) (iceio.IO, error) { return iceio.LocalFS{}, nil }
	cat := &concurrentTestCatalog{metadata: meta, location: metaLoc, fsF: fsF}

	return table.New(table.Identifier{"db", "bucketed"}, meta, metaLoc, fsF, cat)
}

func liveFilePaths(t *testing.T, tbl *table.Table) []string {
	t.Helper()

	tasks, err := tbl.Scan().PlanFiles(context.Background())
	require.NoError(t, err)
	paths := make([]string, 0, len(tasks))
	for _, task := range tasks {
		paths = append(paths, task.File.FilePath())
	}

	return paths
}
