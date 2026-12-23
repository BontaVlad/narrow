import nimib, nimibook
import ../cookbook_theme
import narrow

nbInit(theme = useCookbook)

nbText: """
# Tables

An `ArrowTable` is a set of named columns with the same number of rows. Each
column is a `ChunkedArray`, a list of array chunks, and a `Schema` lists the
field names and types. This page builds tables, reads and changes
columns, and turns a table into record batches. Start with the first recipes
and see [Record Batches](record_batches.html) for the streaming unit.
"""

nbText: """
## Build a table from rows

The quickest way is a `seq` of named tuples. Each tuple is a row, and the
tuple fields become the column names and types. The `seq` must not be empty.
"""

nbCodeInBlock:
  let table = newArrowTable(@[
    (city: "Oslo", population: 709_000),
    (city: "Lima", population: 9_700_000),
  ])
  echo table.nRows, " rows, ", table.nColumns, " columns"
  echo table.schema

nbText: """
## Build a table from a schema and arrays

Use this form when the data is already in columns, or when a column has nulls.
Pass a schema and one array per field, in schema order. The columns must have
the same number of rows. `nRows` and `nColumns` give the shape, and `schema`
returns the field list; echoing it prints one line per field.
"""

nbCodeInBlock:
  let schema = newSchema([
    newField[string]("city"),
    newField[int]("population"),
  ])
  let table = newArrowTable(schema,
    newArray(@["Oslo", "Lima"]),
    newArray(@[709_000, 9_700_000]))
  echo table.nRows, " rows, ", table.nColumns, " columns"
  echo table.schema

nbText: """
## Print a table

`echo` on a table prints the schema, a `----` separator, then each column as
a list of chunks. Here one chunk holds the two values; a table built from
several batches shows more inner lists.
"""

nbCodeInBlock:
  let table = newArrowTable(
    newSchema([newField[string]("city")]),
    newArray(@["Oslo", "Lima"]))
  echo table

nbText: """
## Read a column

`table["name", T]` and `table[idx, T]` return a typed `ChunkedArray[T]`. Index
it, iterate it, or copy it to a seq with `@`. A missing column name raises
`KeyError`. `keys` iterates the column names and `columns` iterates the
fields.
"""

nbCodeInBlock:
  let table = newArrowTable(
    newSchema([
      newField[string]("city"),
      newField[int]("population"),
    ]),
    newArray(@["Oslo", "Lima"]),
    newArray(@[709_000, 9_700_000]))
  let cities = table["city", string]
  echo cities.len, " ", @cities
  echo table[1, int][0]
  for name in table.keys:
    echo name

nbText: """
## Add a column

`addColumn(idx, field, column)` inserts a `ChunkedArray` at position `idx`
and returns a new table; the original is unchanged. The column must have the
same number of rows as the table.
"""

nbCodeInBlock:
  let schema = newSchema([newField[string]("city")])
  let table = newArrowTable(schema, newArray(@["Oslo", "Lima"]))
  let scores = newChunkedArray([newArray(@[88, 91])])
  let withScore = table.addColumn(
    1, newField[int]("score"), scores)
  echo table.nColumns, " -> ", withScore.nColumns
  let col = withScore["score", int]
  echo @col

nbText: """
## Replace a column

`replaceColumn(idx, field, column)` swaps the column at `idx`, allowing a
new name or type, and returns a new table. The original keeps its old column.
"""

nbCodeInBlock:
  let schema = newSchema([
    newField[int]("id"),
    newField[string]("name"),
  ])
  let table = newArrowTable(schema,
    newArray(@[1, 2]),
    newArray(@["ada", "linus"]))
  let names = newChunkedArray([newArray(@["Ada", "Linus"])])
  let fixed = table.replaceColumn(
    1, newField[string]("name"), names)
  let col = fixed["name", string]
  echo @col
  echo table["name", string][0]

nbText: """
## Remove a column

`removeColumn` takes a column name or an index and returns a new table
without that column. An unknown name raises `KeyError`.
"""

nbCodeInBlock:
  let schema = newSchema([
    newField[int]("id"),
    newField[string]("name"),
  ])
  let table = newArrowTable(schema,
    newArray(@[1, 2]),
    newArray(@["ada", "linus"]))
  let slim = table.removeColumn("name")
  let ids = slim["id", int]
  echo slim.nColumns, " ", @ids

nbText: """
## Stack tables with concatenate

`concatenate` stacks tables vertically and returns a new table. The tables
must share the same schema, or it raises `OperationError`.
"""

nbCodeInBlock:
  let schema = newSchema([newField[int]("id")])
  let first = newArrowTable(schema, newArray(@[1, 2]))
  let second = newArrowTable(schema, newArray(@[3]))
  let joined = first.concatenate([second])
  echo joined.nRows
  let ids = joined["id", int]
  echo @ids

nbText: """
## Slice rows

`slice(offset, length)` returns a view of `length` rows starting at `offset`,
sharing the table's data. Notice that the second argument is a length, not an
end index.
"""

nbCodeInBlock:
  let table = newArrowTable(
    newSchema([newField[int]("id")]),
    newArray(@[10, 20, 30, 40, 50]))
  let part = table.slice(1, 3)
  let ids = part["id", int]
  echo part.nRows, " ", @ids
  echo table.nRows

nbText: """
## Iterate batches

`newRecordBatchReader(table)` makes a `RecordBatchReader` over the table's
chunks, and `batches` yields each chunk group as a `RecordBatch`. A table
built from arrays has one chunk group, so this loop runs once.
"""

nbCodeInBlock:
  let table = newArrowTable(
    newSchema([
      newField[int]("id"),
      newField[string]("name"),
    ]),
    newArray(@[1, 2]),
    newArray(@["ada", "linus"]))
  let reader = newRecordBatchReader(table)
  echo reader.schema
  for batch in reader.batches:
    let names = batch["name", string]
    echo batch.nRows, " ", @names

nbText: """
## Validate a table

`validate` checks the table's structure cheaply; `validateFull` also walks
the buffers and is slower. Both return `true` when the table is consistent.
"""

nbCodeInBlock:
  let table = newArrowTable(
    newSchema([newField[int]("id")]),
    newArray(@[1, 2, 3]))
  echo table.validate, " ", table.validateFull
  let part = table.slice(0, 2)
  echo part.validate

nbSave
