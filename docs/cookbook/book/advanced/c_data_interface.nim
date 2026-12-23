import nimib, nimibook
import ../cookbook_theme
import narrow

nbInit(theme = useCookbook)

nbText: """
# Sharing Data over the C Interface

Arrow's C Data Interface moves data between Arrow libraries in one process
without copying: small C structs (`ArrowSchema`, `ArrowArray`,
`ArrowArrayStream`) plus release callbacks that own the Arrow buffers.
narrow exports a schema, a record batch, a reader or a chunked array as a
pointer to one of those structs, and imports such a pointer back into a Nim
value. The recipes handle raw pointers, because that is what the interface is
made of.
"""

nbText: """
## Export and import a schema

`exportSchema()` returns a pointer to a C `ArrowSchema` struct owned by the
caller. To use that schema in narrow again, pass the pointer to
`newSchema(ptr)`: the import takes ownership of the struct, so do not
release it yourself afterwards.
"""

nbCodeInBlock:
  let schema = newSchema([
    newField[int32]("id"), newField[string]("name")])
  let exported = schema.exportSchema()
  echo "exported: ", exported != nil
  let imported = newSchema(exported)
  echo imported.nFields, " fields: ",
    imported[0].name, ", ", imported[1].name

nbText: """
## Export a record batch

`exportRecordBatch()` returns `(cArray, cSchema)`: pointers to a C
`ArrowArray` and `ArrowSchema` describing the batch. The caller owns both
outer structs; their release callbacks own the shared Arrow buffers until a
consumer takes over. Here both are consumed right away: `newSchema` imports
the schema and `newRecordBatch` imports the array.
"""

nbCodeInBlock:
  let schema = newSchema([newField[int32]("id")])
  let batch = newRecordBatch(schema, newArray(@[7'i32, 8, 9]))
  let (cArray, cSchema) = batch.exportRecordBatch()
  echo "exported array: ", cArray != nil,
    ", schema: ", cSchema != nil
  let schemaBack = newSchema(cSchema)
  let batchBack = newRecordBatch(cArray, schemaBack)
  echo batchBack.nRows, " rows, first ",
    batchBack[0, int32][0]

nbText: """
## Export only the array

If the consumer already has the schema, `exportRecordBatchArray()` returns
only the `ArrowArray` pointer and skips creating an `ArrowSchema`. Import it
with `newRecordBatch(ptr, schema)`, which takes ownership of the array; the
schema you pass stays a separate Nim value.
"""

nbCodeInBlock:
  let schema = newSchema([newField[string]("name")])
  let batch = newRecordBatch(schema, newArray(@["ada", "linus"]))
  let cArray = batch.exportRecordBatchArray()
  echo "exported: ", cArray != nil
  let imported = newRecordBatch(cArray, schema)
  echo imported.nRows, " rows: ", @(imported[0, string])

nbText: """
## Export and import a record batch reader

`exportRecordBatchReader()` returns a pointer to an `ArrowArrayStream` owned
by the caller; a C consumer pulls batches through its `get_next` callback.
`importRecordBatchReader(ptr)` takes ownership of that stream and returns a
`RecordBatchReader`; `readAll` drains it into one table. After the import,
do not release the stream yourself.
"""

nbCodeInBlock:
  let schema = newSchema([
    newField[int32]("id"), newField[string]("name")])
  let table = newArrowTable(schema,
    newArray(@[1'i32, 2]), newArray(@["ada", "linus"]))
  let source = newRecordBatchReader(table)
  let stream = source.exportRecordBatchReader()
  echo "exported: ", stream != nil
  let reader = importRecordBatchReader(stream)
  let back = reader.readAll()
  echo back.nRows, " rows: ", @(back["name", string])

nbText: """
## Export and import a chunked array

`exportCArray()` on a `ChunkedArray` returns a pointer to an
`ArrowArrayStream` holding the chunks. `newChunkedArray[T](ptr)` imports it
as a `ChunkedArray[T]`, preserves the chunk boundaries, and takes ownership
of the stream. Choose `T` to match the column's type; the import does not
check it.
"""

nbCodeInBlock:
  let chunks = [newArray(@[1'i32, 2]), newArray(@[3'i32, 4, 5])]
  let column = newChunkedArray(chunks)
  let stream = column.exportCArray()
  echo "stream: ", stream != nil
  let imported = newChunkedArray[int32](stream)
  echo imported.nChunks, " chunks, ", imported.len,
    " rows: ", @imported

nbText: """
## The imported value outlives the exporter

An export's release callback owns the Arrow buffers until a consumer takes
over, and an import moves that ownership into the new Nim value. So once a
pointer is imported, the imported table, batch or column stays valid after
the original Nim exporter goes out of scope.
"""

nbCodeInBlock:
  var imported: RecordBatch
  block:
    let schema = newSchema([newField[int32]("id")])
    let batch = newRecordBatch(schema, newArray(@[4'i32, 5]))
    let cArray = batch.exportRecordBatchArray()
    imported = newRecordBatch(cArray, schema)
  echo imported.nRows, " rows, last ", imported[0, int32][1]

nbText: """
## Who owns what

Every export call returns a pointer the caller owns:

- `exportSchema` returns an `ArrowSchema` pointer.
- `exportRecordBatch` returns an `ArrowArray` and an `ArrowSchema` pointer.
- `exportRecordBatchArray` returns an `ArrowArray` pointer.
- `exportRecordBatchReader` and `exportCArray` return an
  `ArrowArrayStream` pointer.

Pass each pointer either to a C consumer that consumes and releases it, or
to the matching import (`newSchema(ptr)`, `newRecordBatch(ptr, schema)`,
`importRecordBatchReader(ptr)`, `newChunkedArray[T](ptr)`). The import moves
ownership into the new Nim value, which releases the struct and buffers on
destroy. Never do both for the same pointer: narrow does not expose wrappers
that call the release callbacks directly.
"""

nbSave
