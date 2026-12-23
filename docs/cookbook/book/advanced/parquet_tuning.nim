import nimib, nimibook
import ../cookbook_theme
import narrow
import std/[os, tempfiles]

nbInit(theme = useCookbook)

nbText: """
# Parquet Metadata and Tuning

A Parquet file is split into row groups, each a horizontal slice of rows
stored column by column. Each column in a row group is a column chunk, and
may carry statistics: value count, null count, minimum and maximum. This
chapter reads that metadata to skip work, and sets writer properties. For
the basic read and write calls see
[Parquet Files](../files/parquet_files.html).
"""

nbCode:
  let dir = createTempDir("narrow", "cookbook")

nbText: """
## Inspect a file's metadata

`newFileReader(path)` opens a file without reading its data.
`reader.metadata` returns file metadata with the row and column counts and
one `RowGroupMetadata` per row group. Writing with `maxRowGroupLength`
splits the rows into several groups.
"""

nbCodeInBlock:
  let schema = newSchema([
    newField[int32]("age"), newField[string]("name")])
  let table = newArrowTable(schema,
    newArray(@[10'i32, 12, 30, 31, 40, 42]),
    newArray(@["a", "b", "c", "d", "e", "f"]))
  var props = newWriterProperties()
  props.maxRowGroupLength = 3
  writeTable(table, dir / "people.parquet", wp = props)

  let reader = newFileReader(dir / "people.parquet")
  let meta = reader.metadata
  echo meta.nRows, " rows, ", meta.nColumns, " columns, ",
    meta.nRowGroups, " row groups"
  for i in 0 ..< meta.nRowGroups:
    let group = meta.rowGroup(i)
    echo "group ", i, ": ", group.nRows, " rows, ",
      group.nColumns, " columns"
  reader.close()

nbText: """
## Read column statistics

`group.columnChunk(i).statistics` gives the statistics stored for one
column chunk. `valueCount`, `nullCount` and `hasMinMax` are always
available; convert with `toInt32Statistics` (or the matching type) to read
`min` and `max`.
"""

nbCodeInBlock:
  let schema = newSchema([
    newField[int32]("age"), newField[string]("name")])
  let table = newArrowTable(schema,
    newArray(@[25'i32, 31, 40]),
    newArray(@["ada", "linus", "grace"]))
  writeTable(table, dir / "ages.parquet")

  let reader = newFileReader(dir / "ages.parquet")
  let stats = reader.metadata.rowGroup(0).columnChunk(0).statistics
  let ages = stats.toInt32Statistics
  echo "values: ", stats.valueCount, ", nulls: ", stats.nullCount
  echo "has min/max: ", stats.hasMinMax, ", range: ",
    ages.min, "..", ages.max
  reader.close()

nbText: """
## Read one row group or one column

`readRowGroup(i)` reads one row group as a table; pass column indices to
read only those columns of it. `readColumnData(i)` reads one column across
all row groups as an untyped `ChunkedArray`, so convert it with `toTyped`
before reading values.
"""

nbCodeInBlock:
  let schema = newSchema([
    newField[int32]("age"), newField[string]("name")])
  let table = newArrowTable(schema,
    newArray(@[10'i32, 12, 30, 31, 40, 42]),
    newArray(@["a", "b", "c", "d", "e", "f"]))
  var props = newWriterProperties()
  props.maxRowGroupLength = 3
  writeTable(table, dir / "grouped.parquet", wp = props)

  let reader = newFileReader(dir / "grouped.parquet")
  let group = reader.readRowGroup(1)
  echo "group 1: ", group.nRows, " rows, ages ",
    @(group["age", int32])
  let only = reader.readRowGroup(0, @[0])
  echo "group 0, column 0: ", only.nColumns, " column, ages ",
    @(only["age", int32])
  let ages = toTyped[int32](reader.readColumnData(0))
  echo "all ages: ", @(ages.combine)
  reader.close()

nbText: """
## Find row groups a filter can skip

`filterRowGroups(metadata, schema, predicate)` checks each row group's
min/max statistics against the predicate and returns the indices of groups
that can still contain matching rows. It is conservative: a group with no
usable statistics is kept.
"""

nbCodeInBlock:
  let schema = newSchema([
    newField[int32]("age"), newField[string]("name")])
  let table = newArrowTable(schema,
    newArray(@[10'i32, 12, 30, 31, 40, 42]),
    newArray(@["a", "b", "c", "d", "e", "f"]))
  var props = newWriterProperties()
  props.maxRowGroupLength = 3
  writeTable(table, dir / "skip.parquet", wp = props)

  let reader = newFileReader(dir / "skip.parquet")
  let keep = filterRowGroups(reader.metadata, reader.schema,
    col("age") >= 35'i32)
  echo "candidate groups: ", keep
  for i in keep:
    echo "group ", i, ": ",
      @(reader.readRowGroup(i)["age", int32])
  reader.close()

nbText: """
## Filter rows and columns in one read

`readTable(path, predicate, columns)` reads the metadata, skips row groups
that cannot match, reads only the requested columns plus any columns the
predicate needs, filters rows, and returns only `columns`. The predicate
may name a column that is not in `columns`.
"""

nbCodeInBlock:
  let schema = newSchema([
    newField[int32]("age"), newField[string]("name")])
  let table = newArrowTable(schema,
    newArray(@[10'i32, 12, 30, 31, 40, 42]),
    newArray(@["a", "b", "c", "d", "e", "f"]))
  var props = newWriterProperties()
  props.maxRowGroupLength = 3
  writeTable(table, dir / "filtered.parquet", wp = props)

  let result = readTable(dir / "filtered.parquet",
    col("age") >= 35'i32, @["name"])
  echo result.nRows, " rows, ", result.nColumns,
    " column: ", @(result["name", string])

nbText: """
## Set row group and page sizes

`WriterProperties` controls the writer. `maxRowGroupLength` caps rows per
row group; `batchSize` is how many rows are processed at a time;
`dataPageSize` is the target page size and `dictionaryPageSizeLimit` the
dictionary page limit. Pass the object with `writeTable(table, path,
wp = props)`.
"""

nbCodeInBlock:
  var props = newWriterProperties()
  props.maxRowGroupLength = 4
  props.batchSize = 512
  props.dataPageSize = 4096
  props.dictionaryPageSizeLimit = 1024
  echo props.maxRowGroupLength, " ", props.batchSize, " ",
    props.dataPageSize, " ", props.dictionaryPageSizeLimit

  let schema = newSchema([newField[int32]("v")])
  let table = newArrowTable(schema,
    newArray(@[1'i32, 2, 3, 4, 5, 6, 7, 8]))
  writeTable(table, dir / "split.parquet", wp = props)
  let reader = newFileReader(dir / "split.parquet")
  echo reader.nRowGroups, " row groups for ", reader.nRows, " rows"
  reader.close()

nbText: """
## Choose compression and dictionary per column

`setCompression(wp, column, codec)` sets the codec for one column path;
`compression(wp, column)` reads it back. `disableDictionary` and
`enableDictionary` turn dictionary encoding (an index table for repeated
values, on by default) on or off for one column. Each column can use a
different codec.
"""

nbCodeInBlock:
  var props = newWriterProperties()
  props.setCompression("age", GARROW_COMPRESSION_TYPE_SNAPPY)
  props.setCompression("name", GARROW_COMPRESSION_TYPE_ZSTD)
  props.disableDictionary("name")
  echo "age snappy: ",
    props.compression("age") == GARROW_COMPRESSION_TYPE_SNAPPY
  echo "name zstd: ",
    props.compression("name") == GARROW_COMPRESSION_TYPE_ZSTD
  echo "name dictionary: ", props.isDictionaryEnabled("name")

  let schema = newSchema([
    newField[int32]("age"), newField[string]("name")])
  let table = newArrowTable(schema,
    newArray(@[25'i32, 31, 40]),
    newArray(@["ada", "linus", "grace"]))
  writeTable(table, dir / "coded.parquet", wp = props)
  echo "rows read back: ", readTable(dir / "coded.parquet").nRows

nbCode:
  removeDir(dir)

nbSave
