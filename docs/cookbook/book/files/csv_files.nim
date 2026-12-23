import nimib, nimibook
import ../cookbook_theme
import narrow
import std/[os, options, tempfiles]

nbInit(theme = useCookbook)

nbText: """
# CSV Files

CSV stores rows as text separated by a delimiter. `readCSV` parses a file
into an `ArrowTable` and infers each column's type; `writeCsv` turns a table
back into text. This chapter covers reading, writing, delimiters, headers,
column types, null values, and writing in chunks.
"""

nbCode:
  let dir = createTempDir("narrow", "cookbook")

nbText: """
## Read a CSV file

Write a small file and call `readCSV(path)`. The first row is the header by
default, and Arrow infers the column types from the values.
"""

nbCodeInBlock:
  writeFile(dir / "people.csv",
    "id,name,age\n1,ada,34\n2,linus,17\n")
  let table = readCSV(dir / "people.csv")
  echo table.nRows, " rows, ", table.nColumns, " columns"
  echo table.schema
  echo @(table["name", string])

nbText: """
## Write a CSV file

`writeCsv(path, table)` writes a header row and then the data. Strings and
the header are wrapped in double quotes, inner quotes are doubled, and numbers,
dates and booleans stay bare. `quoting = cqNone` leaves the values without
quotes and raises `OperationError` for one that needs them.
"""

nbCodeInBlock:
  let schema = newSchema([newField[int32]("id"), newField[string]("name")])
  let table = newArrowTable(schema,
    newArray(@[1'i32, 2]),
    newArray(@["ada", "linus, jr"]))
  writeCsv(dir / "people.csv", table)
  echo readFile(dir / "people.csv")

nbText: """
## Write nulls

A null becomes an empty field without quotes, so it differs from an empty
string, which is written as `""`. Set `nullString` to write a marker instead.
Do that for a table with one column: there a null is an empty line, and
`readCSV` skips empty lines by default.
"""

nbCodeInBlock:
  let schema = newSchema([newField[int32]("id"), newField[string]("note")])
  let table = newArrowTable(schema,
    newArray(@[1'i32, 2, 3], @[false, true, false]),
    newArray(@["ok", "", ""], @[false, false, true]))
  writeCsv(dir / "nulls.csv", table)
  echo readFile(dir / "nulls.csv")
  writeCsv(dir / "nulls.csv", table, newWriteOptions(nullString = "NA"))
  echo readFile(dir / "nulls.csv")

nbText: """
## Keep column types across a round trip

CSV has no types, so reading infers them again. A float column that holds
only whole numbers comes back as `int64`. Pass the original schema with
`addSchema` to get the same types. The result has only the columns of the
schema, in its order, and a missing column raises `KeyError`.
"""

nbCodeInBlock:
  let schema = newSchema([newField[string]("item"), newField[float64]("price")])
  let table = newArrowTable(schema,
    newArray(@["pen", "ink"]), newArray(@[2.0, 5.0]))
  writeCsv(dir / "prices.csv", table)
  echo "inferred: ", readCSV(dir / "prices.csv").schema["price"]

  var options = newCsvReadOptions()
  options.addSchema(schema)
  let same = readCSV(dir / "prices.csv", options)
  echo "with schema: ", same.schema["price"]
  echo "equal: ", same == table

nbText: """
## Choose the delimiter

Pass `delimiter = some(';')` to `newCsvReadOptions` to read another
delimiter. `newWriteOptions(delimiter = ';')` writes it back; reading and
writing options are separate.
"""

nbCodeInBlock:
  writeFile(dir / "semi.csv", "id;name\n1;ada\n2;linus\n")
  let table = readCSV(dir / "semi.csv",
    newCsvReadOptions(delimiter = some(';')))
  echo table.schema
  writeCsv(dir / "out.csv", table, newWriteOptions(delimiter = ';'))
  echo readFile(dir / "out.csv")

nbText: """
## Read a file without a header row

Set `generateColumnNames = some(true)` to read every line as data. Columns
get the names `f0`, `f1`, and so on.
"""

nbCodeInBlock:
  writeFile(dir / "rows.csv", "1,ada\n2,linus\n")
  let options = newCsvReadOptions(generateColumnNames = some(true))
  let table = readCSV(dir / "rows.csv", options)
  echo table.schema
  echo @(table["f1", string])

nbText: """
## Name the columns yourself

When a file has no header, call `setColumnNames` with the names you want.
The first line stays data, and the names you pass become the schema.
"""

nbCodeInBlock:
  writeFile(dir / "rows.csv", "1,ada\n2,linus\n")
  var options = newCsvReadOptions()
  options.setColumnNames(@["id", "name"])
  let table = readCSV(dir / "rows.csv", options)
  echo table.schema
  echo @(table["id", int64])

nbText: """
## Force a column type

Inference turns `01234` into the integer `1234` and loses the leading zero.
`addColumnType` pins one column to an Arrow type and leaves the others to
inference.
"""

nbCodeInBlock:
  writeFile(dir / "zips.csv", "name,zip\nada,01234\nlinus,02134\n")
  let inferred = readCSV(dir / "zips.csv")
  echo "inferred: ", inferred["zip", int64][0]

  var options = newCsvReadOptions()
  options.addColumnType("zip", newGType(string))
  let typed = readCSV(dir / "zips.csv", options)
  echo "kept: ", @(typed["zip", string])

nbText: """
## Treat text as null

By default an empty field in a string column is an empty string, and `NA`
stays text. Set `allowNullStrings = some(true)` and add spellings with
`addNullValue` to turn matching fields into nulls. `tryGet` returns `none`
for a null slot and `some(value)` for a present value.
"""

nbCodeInBlock:
  writeFile(dir / "notes.csv", "id,note\n1,NA\n2,ok\n3,\n")
  var options = newCsvReadOptions(allowNullStrings = some(true))
  options.addNullValue("NA")
  let table = readCSV(dir / "notes.csv", options)
  let notes = table["note", string]
  for i in 0 ..< notes.len:
    echo i, ": ", notes.tryGet(i)

nbText: """
## Write a file in pieces

Open an output stream once and call `writeCsv` on each table. Every call
writes a header by default, so pass `includeHeader = false` after the first.
The stream is closed when the `with` block ends.
"""

nbCodeInBlock:
  let path = dir / "chunks.csv"
  let schema = newSchema([newField[int32]("id"), newField[string]("name")])
  let fs = newFileSystem(path)
  with fs.openOutputStream(path), stream:
    let first = newArrowTable(schema,
      newArray(@[1'i32]), newArray(@["ada"]))
    writeCsv(first, newWriteOptions(), stream)
    let second = newArrowTable(schema,
      newArray(@[2'i32]), newArray(@["linus"]))
    writeCsv(second, newWriteOptions(includeHeader = false), stream)
  echo readFile(path)

nbText: """
## Read and write a compressed file

`writeCsv` and `readCSV` also take a stream. Wrap the file in a compressed
stream to work with `.csv.gz` directly; the codec comes from the extension.
"""

nbCodeInBlock:
  let path = dir / "people.csv.gz"
  let people = newArrowTable(@[
    (id: 1'i32, name: "ada"),
    (id: 2'i32, name: "linus"),
  ])
  let fs = newFileSystem(path)
  with fs.openCompressedOutputStream(path), stream:
    writeCsv(people, newWriteOptions(), stream)
  with fs.openCompressedInputStream(path), stream:
    let back = readCSV(stream)
    echo @(back["name", string])

nbCode:
  removeDir(dir)

nbSave
