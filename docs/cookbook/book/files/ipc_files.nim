import nimib, nimibook
import ../cookbook_theme
import narrow
import std/[os, tempfiles]

nbInit(theme = useCookbook)

nbText: """
# Arrow IPC and Feather

Arrow IPC is Arrow's own binary format: it stores the schema and column
buffers directly, so types survive exactly and readers skip decoding.
Feather is a file format built on IPC for fast local column reads. Pick IPC
or Feather when both ends speak Arrow and speed matters; pick
[Parquet](../files/parquet_files.html) for compressed long-term storage and
for tools that read Parquet. The recipes start with whole files, then show
streams, batches, memory mapping and Feather compression.
"""

nbCode:
  let dir = createTempDir("narrow", "cookbook")

nbText: """
## Write and read an Arrow IPC file

`writeIpcFile` writes a table and its schema to one file, and `readIpcFile`
reads them back. The file has a footer, so a reader can seek to any record
batch. A record batch is a chunk of rows stored together in column form.
"""

nbCodeInBlock:
  let trips = newArrowTable(@[
    (city: "Oslo", km: 12.5),
    (city: "Lima", km: 7.0),
    (city: "Rome", km: 3.5),
  ])
  let path = dir / "trips.arrow"
  writeIpcFile(path, trips)
  let back = readIpcFile(path)
  echo back.nRows, " rows, ", back.nColumns, " columns"
  echo back.schema
  echo "equal: ", back == trips

nbText: """
## Use the stream format

The stream format has no footer: you write batches forward and read them
forward. Use it for pipes or files that are only read start to finish; use
the file format when you need random access.
"""

nbCodeInBlock:
  let table = newArrowTable(@[
    (region: "eu", n: 12'i32),
    (region: "us", n: 9'i32),
  ])
  let path = dir / "counts.arrows"
  writeIpcStream(path, table)
  let back = readIpcStream(path)
  echo back.nRows, " rows, equal: ", back == table

nbText: """
## Read a stream batch by batch

`newIpcStreamReader` reads a stream file sequentially and yields each
record batch as it arrives, so memory stays bounded. Keep the input stream
in its own scope so it closes after the loop.
"""

nbCodeInBlock:
  let schema = newSchema([newField[int32]("n")])
  let chunks = newChunkedArray([newArray(@[1'i32]),
    newArray(@[2'i32, 3])])
  writeIpcStream(dir / "chunks.arrows", newArrowTable(schema, chunks))

  let fs = newFileSystem("file://" & dir)
  with fs.openInputStream(dir / "chunks.arrows"), input:
    let reader = newIpcStreamReader(input)
    for batch in reader.batches:
      echo "batch rows: ", batch.nRows

nbText: """
## Write a file one batch at a time

`newIpcFileWriter` adds batches as they arrive. After closing, the file
reader reports how many batches were written and can fetch any one batch by
index.
"""

nbCodeInBlock:
  let schema = newSchema([newField[int32]("n"),
    newField[string]("city")])
  let path = dir / "batches.arrow"
  let fs = newFileSystem("file://" & dir)

  let writer = newIpcFileWriter(fs, path, schema)
  writer.writeRecordBatch(newRecordBatch(schema,
    newArray(@[1'i32]), newArray(@["Oslo"])))
  writer.writeRecordBatch(newRecordBatch(schema,
    newArray(@[2'i32, 3]), newArray(@["Lima", "Rome"])))
  writer.close()

  let reader = newIpcFileReader(fs, path)
  echo reader.nRecordBatches, " batches"
  echo "batch 1: ", reader.readRecordBatch(1).nRows, " rows"

nbText: """
## Memory-map an IPC file

On a local filesystem, `newIpcFileReader(fs, path)` memory-maps the file by
default, so batches point into the mapped pages instead of being copied.
Do not truncate or rewrite the file while the data is in use; pass
`memoryMap = false` for ordinary file reads.
"""

nbCodeInBlock:
  let table = newArrowTable(@[
    (id: 1'i64, km: 3.5),
    (id: 2'i64, km: 4.0),
  ])
  let path = dir / "mapped.arrow"
  writeIpcFile(path, table)

  let fs = newLocalFileSystem()
  let reader = newIpcFileReader(fs, path)
  let back = reader.readAll()
  echo back.nRows, " rows, first km: ", back["km", float64][0]

nbText: """
## Write and read a Feather file

`writeFeatherFile` and `readFeatherFile` are the short path for Feather
files. Tables read back keep their Arrow schema and compare equal to the
original.
"""

nbCodeInBlock:
  let table = newArrowTable(@[
    (city: "Oslo", km: 12.5),
    (city: "Lima", km: 7.0),
  ])
  let path = dir / "cities.feather"
  writeFeatherFile(path, table)
  let back = readFeatherFile(path)
  echo back.nRows, " rows, equal: ", back == table

nbText: """
## Read only some columns from Feather

Pass column names to `readFeatherFile` to load just those columns. Useful
for wide files where you only need a few fields.
"""

nbCodeInBlock:
  let table = newArrowTable(@[
    (city: "Oslo", km: 12.5, region: "no"),
    (city: "Lima", km: 7.0, region: "pe"),
  ])
  let path = dir / "columns.feather"
  writeFeatherFile(path, table)
  let part = readFeatherFile(path, ["city", "region"])
  echo part.nColumns, " columns: ", part["city", string].combine.toSeq

nbText: """
## Compress a Feather file with ZSTD

Feather files use LZ4 by default. ZSTD makes smaller files, and
`GARROW_COMPRESSION_TYPE_UNCOMPRESSED` turns compression off; other codecs
raise `OperationError`. Set `compression` on `FeatherWriteProperties` and pass
the properties when writing; check the
codec name with `newCodec(...).name`.
"""

nbCodeInBlock:
  let table = newArrowTable(@[
    (city: "Oslo", km: 12.5),
    (city: "Lima", km: 7.0),
  ])
  let props = newFeatherWriteProperties()
  props.compression = GARROW_COMPRESSION_TYPE_ZSTD
  let path = dir / "zstd.feather"
  writeFeatherFile(path, table, props)
  echo "codec: ", newCodec(props.compression).name
  echo "equal: ", readFeatherFile(path) == table

removeDir(dir)

nbSave
