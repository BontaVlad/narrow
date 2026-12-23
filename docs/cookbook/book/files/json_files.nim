import nimib, nimibook
import ../cookbook_theme
import narrow
import std/[os, options, tempfiles]

nbInit(theme = useCookbook)

nbText: """
# JSON Files

`readJSON` reads line-delimited JSON (JSON Lines or NDJSON): one JSON object
per line, one row per object. It infers the schema from the values it sees.
This chapter covers reading files and streams, inferred types, missing and
unexpected fields, nested values, and fixing column types after reading.
"""

nbCode:
  let dir = createTempDir("narrow", "cookbook")

nbText: """
## Read a line-delimited JSON file

Write one JSON object per line and call `readJSON(path)`. Each object
becomes a row, and its keys become columns.
"""

nbCodeInBlock:
  writeFile(dir / "people.jsonl",
    "{\"id\": 1, \"name\": \"ada\"}\n" &
    "{\"id\": 2, \"name\": \"linus\"}\n")
  let table = readJSON(dir / "people.jsonl")
  echo table.nRows, " rows, ", table.nColumns, " columns"
  echo @(table["name", string])

nbText: """
## See how values map to types

JSON integers become `int64`, decimals become `double`, booleans become
`bool`, and strings become `string`. A key whose value is null takes its type
from the other rows.
"""

nbCodeInBlock:
  writeFile(dir / "values.jsonl",
    "{\"n\": 1, \"f\": 2.5, \"b\": true, \"s\": \"hi\"}\n" &
    "{\"n\": 2, \"f\": 3.0, \"b\": false, \"s\": \"yo\"}\n")
  let table = readJSON(dir / "values.jsonl")
  echo table.schema
  echo table["n", int64][0], " ", table["f", float64][0], " ",
    table["b", bool][0]

nbText: """
## Read null and missing values

A missing key and an explicit `null` both become a null slot. Use `tryGet`
to get an `Option`, so null and absent rows come back as `none`.
"""

nbCodeInBlock:
  writeFile(dir / "notes.jsonl",
    "{\"id\": 1, \"note\": \"first\"}\n" &
    "{\"id\": 2}\n" &
    "{\"id\": 3, \"note\": null}\n")
  let table = readJSON(dir / "notes.jsonl")
  let notes = table["note", string]
  for i in 0 ..< notes.len:
    echo i, ": ", notes.tryGet(i)

nbText: """
## Read rows with unexpected fields

Keys that appear in any row become columns; rows without them get null. The
`unexpectedFieldBehavior` option (`Ignore`, `Error`, `InferType`) only applies
when a schema is supplied, and narrow's JSON options do not take one, so every
key seen is kept as a column.
"""

nbCodeInBlock:
  writeFile(dir / "extra.jsonl",
    "{\"id\": 1, \"name\": \"ada\"}\n" &
    "{\"id\": 2, \"name\": \"linus\", \"email\": \"linus@example.com\"}\n")
  let table = readJSON(dir / "extra.jsonl")
  echo table.schema
  let emails = table["email", string]
  echo "row 0 has email: ", emails.isValid(0)
  echo "row 1 email: ", emails[1]

nbText: """
## Read nested objects and lists

A JSON array becomes an Arrow list and a JSON object becomes an Arrow
struct. The schema shows the nested child types, and the table prints the
nested values.
"""

nbCodeInBlock:
  writeFile(dir / "nested.jsonl",
    "{\"id\": 1, \"tags\": [\"a\", \"b\"], " &
    "\"meta\": {\"ok\": true, \"n\": 3}}\n" &
    "{\"id\": 2, \"tags\": [], " &
    "\"meta\": {\"ok\": false, \"n\": 4}}\n")
  let table = readJSON(dir / "nested.jsonl")
  echo table

nbText: """
## Give columns a fixed schema

The JSON reader infers types from the data. To get a fixed schema, read the
table and cast columns by name with `castTable` and `newGType`. Columns not
listed keep their inferred type.
"""

nbCodeInBlock:
  writeFile(dir / "scores.jsonl",
    "{\"id\": 1, \"score\": 10}\n" &
    "{\"id\": 2, \"score\": 9.5}\n")
  let table = readJSON(dir / "scores.jsonl")
  let fixed = castTable(table,
    [("id", newGType(int32)), ("score", newGType(float32))])
  echo fixed.schema
  echo @(fixed["score", float32])

nbText: """
## Read JSON from a stream

When the data is behind a stream, open an input stream and wrap it with
`newJsonReader`. `read()` consumes the stream into a table, just like
`readJSON` does for a path.
"""

nbCodeInBlock:
  writeFile(dir / "people.jsonl",
    "{\"id\": 1, \"name\": \"ada\"}\n" &
    "{\"id\": 2, \"name\": \"linus\"}\n")
  let path = dir / "people.jsonl"
  let fs = newFileSystem(path)
  with fs.openInputStream(path), stream:
    let reader = newJsonReader(stream, newJsonReadOptions())
    let table = reader.read()
    echo table.nRows, " rows: ", @(table["name", string])

nbCode:
  removeDir(dir)

nbSave
