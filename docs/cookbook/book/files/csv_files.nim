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

`writeCsv(path, table)` writes a header row and then the data. Fields that
contain the delimiter, a quote or a newline are wrapped in double quotes, and
inner quotes are doubled.
"""

nbCodeInBlock:
  let schema = newSchema([newField[int32]("id"), newField[string]("name")])
  let table = newArrowTable(schema,
    newArray(@[1'i32, 2]),
    newArray(@["ada", "linus, jr"]))
  writeCsv(dir / "people.csv", table)
  echo readFile(dir / "people.csv")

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

nbCode:
  removeDir(dir)

nbSave
