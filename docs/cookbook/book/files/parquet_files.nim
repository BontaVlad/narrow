import nimib, nimibook
import ../cookbook_theme
import narrow
import std/[os, tempfiles]

nbInit(theme = useCookbook)

nbText: """
# Parquet Files

Parquet is a columnar file format: values are stored column by column, in
row groups (horizontal slices of rows, the unit Parquet reads and compresses).
This chapter writes and reads tables, skips unneeded columns and rows,
compresses files, and works one row group or piece at a time. For metadata,
statistics and writer tuning see
[Parquet Metadata and Tuning](../advanced/parquet_tuning.html).
"""

nbCode:
  let dir = createTempDir("narrow", "cookbook")

nbText: """
## Write a Parquet file

`writeTable(table, path)` writes an `ArrowTable` and closes the file before
it returns. A table needs named columns, so build a schema and matching
arrays first.
"""

nbCodeInBlock:
  let schema = newSchema([
    newField[int32]("id"), newField[string]("name"), newField[int32]("age")])
  let table = newArrowTable(schema,
    newArray(@[1'i32, 2, 3]),
    newArray(@["ada", "linus", "grace"]),
    newArray(@[34'i32, 17, 29]))
  writeTable(table, dir / "people.parquet")
  echo "written: ", getFileSize(dir / "people.parquet") > 0

nbText: """
## Read a Parquet file

`readTable(path)` loads the whole file into an `ArrowTable`. Read a column by
name with its Nim type; the type is checked against the file's schema.
"""

nbCodeInBlock:
  let schema = newSchema([
    newField[int32]("id"), newField[string]("name"), newField[int32]("age")])
  let table = newArrowTable(schema,
    newArray(@[1'i32, 2, 3]),
    newArray(@["ada", "linus", "grace"]),
    newArray(@[34'i32, 17, 29]))
  writeTable(table, dir / "people.parquet")

  let loaded = readTable(dir / "people.parquet")
  echo loaded.nRows, " rows, ", loaded.nColumns, " columns"
  echo loaded.schema
  echo @(loaded["name", string])

nbText: """
## Read only some columns

Pass a list of column names to `readTable` to load just those columns, in
that order. Unlisted columns are not read from disk. An unknown name raises
`KeyError`.
"""

nbCodeInBlock:
  let schema = newSchema([
    newField[int32]("id"), newField[string]("name"), newField[int32]("age")])
  let table = newArrowTable(schema,
    newArray(@[1'i32, 2, 3]),
    newArray(@["ada", "linus", "grace"]),
    newArray(@[34'i32, 17, 29]))
  writeTable(table, dir / "people.parquet")

  let names = readTable(dir / "people.parquet", @["name", "age"])
  echo names.nColumns, " columns: ", names.schema[0].name, ", ",
    names.schema[1].name
  echo @(names["name", string])

nbText: """
## Read only matching rows

Pass a filter expression to `readTable` to keep the matching rows. The
filter uses the expression DSL; row groups whose statistics rule out a match
are skipped. The filter columns are not added to the result unless asked for.
"""

nbCodeInBlock:
  let schema = newSchema([
    newField[int32]("id"), newField[string]("name"), newField[int32]("age")])
  let table = newArrowTable(schema,
    newArray(@[1'i32, 2, 3]),
    newArray(@["ada", "linus", "grace"]),
    newArray(@[34'i32, 17, 29]))
  writeTable(table, dir / "people.parquet")

  let adults = readTable(dir / "people.parquet", col("age") >= 18'i32)
  echo adults.nRows, " rows"
  echo @(adults["name", string])

nbText: """
## Read matching rows and only some columns

Combine a filter with a column list. You can filter on a column that you do
not select; it is read for the filter and dropped from the result.
"""

nbCodeInBlock:
  let schema = newSchema([
    newField[int32]("id"), newField[string]("name"), newField[int32]("age")])
  let table = newArrowTable(schema,
    newArray(@[1'i32, 2, 3]),
    newArray(@["ada", "linus", "grace"]),
    newArray(@[34'i32, 17, 29]))
  writeTable(table, dir / "people.parquet")

  let names = readTable(dir / "people.parquet",
    col("age") >= 18'i32, @["name"])
  echo names.nColumns, " column: ", names.schema[0].name
  echo @(names["name", string])

nbText: """
## Compress a file

Create `WriterProperties`, set a codec per column path, and pass it as `wp`
to `writeTable`. Compression is off by default. An empty path does not set a
default for all columns; set each column name you want compressed.
"""

nbCodeInBlock:
  var values: seq[string]
  for i in 0 ..< 1000:
    values.add("value-" & $i)
  let schema = newSchema([newField[string]("text")])
  let table = newArrowTable(schema, newArray(values))
  writeTable(table, dir / "plain.parquet")

  var wp = newWriterProperties()
  wp.setCompression("text", GARROW_COMPRESSION_TYPE_ZSTD)
  writeTable(table, dir / "zstd.parquet", wp = wp)
  echo wp.compression("text")
  echo "smaller: ",
    getFileSize(dir / "zstd.parquet") < getFileSize(dir / "plain.parquet")

nbText: """
## Read one row group at a time

A `FileReader` exposes the file's row group count. Use it when a file is
larger than memory: `readRowGroup(i)` returns one group as a table, and an
optional index list reads only some columns of it. The writer splits groups
at `maxRowGroupLength`.
"""

nbCodeInBlock:
  let schema = newSchema([
    newField[int32]("id"), newField[string]("name"), newField[int32]("age")])
  let table = newArrowTable(schema,
    newArray(@[1'i32, 2, 3, 4]),
    newArray(@["ada", "linus", "grace", "alan"]),
    newArray(@[34'i32, 17, 29, 41]))
  var wp = newWriterProperties()
  wp.maxRowGroupLength = 2
  writeTable(table, dir / "groups.parquet", wp = wp)

  let reader = newFileReader(dir / "groups.parquet")
  echo reader.nRowGroups, " row groups"
  for i in 0 ..< reader.nRowGroups:
    let group = reader.readRowGroup(i)
    echo "group ", i, ": ", @(group["name", string])
  reader.close()

nbText: """
## Write a file in pieces

For streaming producers, open a `FileWriter` and write each batch into its
own buffered row group. `close()` is required: it flushes buffered data and
writes the file footer.
"""

nbCodeInBlock:
  let schema = newSchema([
    newField[int32]("id"), newField[string]("name"), newField[int32]("age")])
  let batches = [
    newRecordBatch(schema,
      newArray(@[1'i32, 2]), newArray(@["ada", "linus"]),
      newArray(@[34'i32, 17])),
    newRecordBatch(schema,
      newArray(@[3'i32]), newArray(@["grace"]), newArray(@[29'i32]))]
  let writer = newFileWriter(dir / "pieces.parquet", schema,
    newWriterProperties())
  for batch in batches:
    writer.newBufferedRowGroup()
    writer.writeRecordBatch(batch)
  writer.close()

  let reader = newFileReader(dir / "pieces.parquet")
  echo reader.nRowGroups, " row groups, ", reader.nRows, " rows"
  echo @(reader.readRowGroup(1)["name", string])
  reader.close()

nbCode:
  removeDir(dir)

nbSave
