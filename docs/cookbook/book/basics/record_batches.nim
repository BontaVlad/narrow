import nimib, nimibook
import ../cookbook_theme
import narrow
import std/[options]

nbInit(theme = useCookbook)

nbText: """
# Record Batches

A `RecordBatch` is a group of equal-length arrays that share a schema. It is
the unit Arrow streams, reads, and writes. This page builds batches, reads
their columns and cells, slices and edits them, and moves batches to and from
tables.
"""

nbText: """
## Build a batch from a schema and sequences

`newRecordBatch(schema, ...)` takes one column per field, as Nim sequences or
`Array[T]` values of equal length. Columns are placed in schema order.
"""

nbCodeInBlock:
  let schema = newSchema([
    newField[int]("id"),
    newField[string]("name"),
  ])
  let batch = newRecordBatch(schema,
    @[1, 2, 3],
    @["ada", "linus", "grace"])
  echo batch.nRows, " rows, ", batch.nColumns, " columns"
  echo batch.schema

nbText: """
## Print a batch

`echo` on a batch prints each column name and its values, one column after
another. Null slots print as `null`.
"""

nbCodeInBlock:
  let batch = newRecordBatch(
    newSchema([
      newField[int]("id"),
      newField[string]("name"),
    ]),
    @[1, 2],
    @["ada", "linus"])
  echo batch

nbText: """
## Read a column

`batch["name", T]` and `batch[idx, T]` return a column as a typed `Array[T]`.
`getColumnName` gives a column name, and `columns` iterates the schema fields.
A missing name raises `KeyError`.
"""

nbCodeInBlock:
  let schema = newSchema([
    newField[int]("id"),
    newField[string]("name"),
  ])
  let batch = newRecordBatch(schema,
    @[1, 2, 3],
    @["ada", "linus", "grace"])
  let ids = batch["id", int]
  echo ids.len, " ", @ids
  echo batch.getColumnName(1)
  for field in batch.columns:
    echo field

nbText: """
## Build a batch with a builder

`newRecordBatchBuilder(schema)` gives one `ArrayBuilder` per column through
`columnBuilder[T](builder, idx)`. Append values, then call `flush` to get a
`RecordBatch`. `flush` leaves the builders empty, ready for the next batch.
"""

nbCodeInBlock:
  let schema = newSchema([
    newField[int]("id"),
    newField[string]("name"),
  ])
  var builder = newRecordBatchBuilder(schema)
  columnBuilder[int](builder, 0).appendValues(@[1, 2])
  columnBuilder[string](builder, 1).append("ada")
  columnBuilder[string](builder, 1).appendNull()
  let batch = builder.flush()
  echo batch.nRows, " ", batch.isNull(1, "name")

nbText: """
## Read one cell and check for nulls

`tryGet[T](batch, row, colName)` returns `some(value)` or `none` for a null
slot, an out-of-range row, or a missing column. `isNull` and `isValid` test
one cell directly.
"""

nbCodeInBlock:
  let schema = newSchema([
    newField[string]("name"),
    newField[int]("age"),
  ])
  let batch = newRecordBatch(
    schema,
    newArray(@["ada", "linus"], [false, false]),
    newArray(@[36, 0], [false, true]))
  echo batch.isNull(1, "age")
  echo tryGet[int](batch, 1, "age").isNone
  echo tryGet[int](batch, 0, "age").get
  echo tryGet[int](batch, 0, "missing").isNone

nbText: """
## Slice a batch

`slice(offset, length)` returns a sub-batch sharing data with the original.
The second argument is a length, not an end index.
"""

nbCodeInBlock:
  let batch = newRecordBatch(
    newSchema([newField[int]("id")]),
    @[10, 20, 30, 40])
  let part = batch.slice(1, 2)
  let ids = part["id", int]
  echo part.nRows, " ", @ids

nbText: """
## Add or remove a column

`addColumn` inserts an `Array` at a `uint` position and `removeColumn`
deletes the column at a `uint` position; both return a new batch. The added
array must have the batch's row count.
"""

nbCodeInBlock:
  let schema = newSchema([
    newField[int]("id"),
    newField[string]("name"),
  ])
  let batch = newRecordBatch(schema, @[1, 2], @["ada", "linus"])
  let flagged = batch.addColumn(
    2'u, newField[bool]("active"), newArray(@[true, false]))
  echo flagged.nColumns, " ", flagged.getColumnName(2)
  let slim = flagged.removeColumn(1'u)
  echo slim.nColumns, " ", slim.getColumnName(1)

nbText: """
## Build a table from batches and split it back

`newArrowTable(schema, b1, b2)` stacks batches into a table, one chunk per
batch. `newRecordBatchReader(table)` turns the table back into a reader whose
`batches` iterator yields those chunks as batches.
"""

nbCodeInBlock:
  let schema = newSchema([newField[int]("id")])
  let first = newRecordBatch(schema, @[1, 2])
  let second = newRecordBatch(schema, @[3])
  let table = newArrowTable(schema, first, second)
  let ids = table["id", int]
  echo table.nRows, " rows, ", ids.nChunks, " chunks"
  let reader = newRecordBatchReader(table)
  for batch in reader.batches:
    let part = batch["id", int]
    echo batch.nRows, " ", @part

nbText: """
## Read all batches into a table

`readAll` consumes the reader and returns one `ArrowTable` with every batch.
The result compares equal to the original table with `==`.
"""

nbCodeInBlock:
  let schema = newSchema([newField[int]("id")])
  let table = newArrowTable(schema, newArray(@[1, 2, 3]))
  let reader = newRecordBatchReader(table)
  let loaded = reader.readAll()
  echo loaded.nRows, " ", loaded == table

nbText: """
## Iterate over a list of batches

`newRecordBatchIterator` wraps a sequence of batches so you can iterate it.
`next()` returns `some(batch)` or `none` at the end, and `toList()` collects
the remaining batches into a sequence. The iterator is consumed, so read it
once.
"""

nbCodeInBlock:
  let schema = newSchema([newField[int]("id")])
  let first = newRecordBatch(schema, @[1, 2])
  let second = newRecordBatch(schema, @[3, 4, 5])
  let reader = newRecordBatchIterator(@[first, second])
  for batch in reader:
    echo batch.nRows
  echo reader.next().isNone

nbSave
