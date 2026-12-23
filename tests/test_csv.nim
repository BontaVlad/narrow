import std/[os, options, sets, sequtils, strutils]
import unittest2
import testfixture
import ../src/narrow/[core/ffi, core/error, io/filesystem, io/compressed, io/json, tabular/table, io/csv, types/gtypes, column/metadata, column/primitive, tabular/batch]

suite "Reading CSV":

  test "read csv file localFileSystem":
    let uri = getCurrentDir() & "/tests/customers-100.csv"
    let table = readCSV(uri)
    check table.nRows == 100

  test "read csv file with full uri":
    let uri = fileUri(getCurrentDir() / "tests/customers-100.csv")
    let table = readCSV(uri)
    check table.nRows == 100

  test "read csv file with custom delimiter":
    let uri = getCurrentDir() & "/tests/email.csv"
    var options = newCsvReadOptions(delimiter=some(';'))

    let table = readCSV(uri, options)
    check table.nRows == 4

  test "read csv file with custom delimiter and column filtering":
    let uri = getCurrentDir() & "/tests/email.csv"
    var options = newCsvReadOptions(delimiter=some(';'))

    let schema = newSchema(@[newField[string]("First name"), newField[string]("Last name")])
    options.addSchema(schema)

    let table = readCSV(uri, options)
    check table.nRows == 4
    let tblKeys = toHashSet(table.keys.toSeq)
    check len(tblKeys) == 2
    check "First name" in tblKeys
    check "Last name" in tblKeys

suite "Writing CSV - ArrowTable":
  let schema = newSchema([
    newField[bool]("alive"),
    newField[string]("name")
  ])

  let
    alive = newArray(@[true, true, false])
    name = newArray(@["a", "b", "c"])
    opt = newWriteOptions(batchSize=1)

  var fixture: TestFixture

  setup:
    # Auto-detect test name - will create isolated directory per test
    fixture = newTestFixture("test_io/csv")

  teardown:
    fixture.cleanup()

  test "write table to io/csv file localFileSystem":
    let table = newArrowTable(schema, alive, name)
    let uri = fixture / "written_table.csv"

    writeCsv(uri, table, opt)
    let inTable = readCSV(uri)
    check table.equal(inTable)
    check table == inTable

  test "write table with multiple data types":
    let multiSchema = newSchema([
      newField[int32]("id"),
      newField[string]("name"),
      newField[float64]("score"),
      newField[bool]("active")
    ])
    let ids = newArray(@[1'i32, 2'i32, 3'i32])
    let names = newArray(@["alice", "bob", "charlie"])
    let scores = newArray(@[95.5'f64, 87.2'f64, 92.1'f64])
    let actives = newArray(@[true, false, true])
    
    let table = newArrowTable(multiSchema, ids, names, scores, actives)
    let uri = fixture / "written_multi.csv"
    
    writeCsv(uri, table, newWriteOptions())
    let inTable = readCSV(uri)
    check table.nRows == inTable.nRows
    check table.nColumns == inTable.nColumns

  test "write empty table":
    let emptySchema = newSchema([
      newField[int32]("col1"),
      newField[string]("col2")
    ])
    let emptyTable = newArrowTable(emptySchema, newArray[int32](@[]), newArray[string](@[]))
    let uri = fixture / "written_empty.csv"
    
    writeCsv(uri, emptyTable, newWriteOptions())
    let inTable = readCSV(uri)
    check inTable.nRows == 0

suite "Writing CSV - RecordBatch":
  let schema = newSchema([
    newField[bool]("alive"),
    newField[string]("name")
  ])

  let
    alive = newArray(@[true, true, false])
    name = newArray(@["a", "b", "c"])
    opt = newWriteOptions(batchSize=1)

  var fixture: TestFixture

  setup:
    fixture = newTestFixture("test_io/csv")

  teardown:
    fixture.cleanup()

  test "write record batch to io/csv file":
    let rb = newRecordBatch(schema, alive, name)
    let uri = fixture / "written_batch.csv"

    writeCsv(uri, rb, opt)
    let inTable = readCSV(uri)
    check rb.nRows == inTable.nRows
    check rb.nColumns == inTable.nColumns

  test "write record batch with multiple types":
    let multiSchema = newSchema([
      newField[int32]("id"),
      newField[string]("name"),
      newField[float64]("value")
    ])
    let ids = newArray(@[10'i32, 20'i32, 30'i32])
    let names = newArray(@["x", "y", "z"])
    let values = newArray(@[1.1'f64, 2.2'f64, 3.3'f64])
    
    let rb = newRecordBatch(multiSchema, ids, names, values)
    let uri = fixture / "written_batch_multi.csv"
    
    writeCsv(uri, rb, newWriteOptions())
    let inTable = readCSV(uri)
    check rb.nRows == inTable.nRows
    check rb.nColumns == inTable.nColumns

  test "write large record batch with batching":
    var ids: seq[int32]
    var names: seq[string]
    for i in 0..<100:
      ids.add(i.int32)
      names.add("name_" & $i)
    
    let largeSchema = newSchema([
      newField[int32]("id"),
      newField[string]("name")
    ])
    let rb = newRecordBatch(largeSchema, newArray(ids), newArray(names))
    let uri = fixture / "written_batch_large.csv"
    
    writeCsv(uri, rb, newWriteOptions(batchSize=25))
    let inTable = readCSV(uri)
    check rb.nRows == inTable.nRows
    check rb.nColumns == inTable.nColumns

suite "WriteOptions":
  test "default write options":
    let opts = newWriteOptions()
    check opts.includeHeader == true
    check opts.batchSize == 1024
    check opts.delimiter == ','
    check opts.nullString == ""
    check opts.eol == "\n"

  test "custom write options":
    let opts = newWriteOptions(
      includeHeader=false,
      batchSize=100,
      delimiter=';',
      nullString="NULL",
      eol="\r\n"
    )
    check opts.includeHeader == false
    check opts.batchSize == 100
    check opts.delimiter == ';'
    check opts.nullString == "NULL"
    check opts.eol == "\r\n"

suite "CSV Round-trip":
  var fixture: TestFixture

  setup:
    fixture = newTestFixture("test_io/csv")

  teardown:
    fixture.cleanup()

  test "write and read back preserves data":
    let schema = newSchema([
      newField[int32]("id"),
      newField[string]("name"),
      newField[bool]("active")
    ])
    let ids = newArray(@[1'i32, 2'i32, 3'i32, 4'i32])
    let names = newArray(@["alpha", "beta", "gamma", "delta"])
    let actives = newArray(@[true, false, true, false])
    
    let table = newArrowTable(schema, ids, names, actives)
    let uri = fixture / "written_roundtrip.csv"
    
    writeCsv(uri, table, newWriteOptions())
    let restored = readCSV(uri)
    
    check table.nRows == restored.nRows
    check table.nColumns == restored.nColumns

suite "Writing CSV - exact output":

  var fixture: TestFixture

  setup:
    fixture = newTestFixture("test_io/csv_output")

  teardown:
    fixture.cleanup()

  template written(data: untyped, opt: csv.WriteOptions = newWriteOptions()): string =
    let path = fixture / "out.csv"
    writeCsv(path, data, opt)
    readFile(path)

  proc people(): ArrowTable =
    newArrowTable(
      newSchema([newField[int32]("id"), newField[string]("name")]),
      newArray(@[1'i32, 2, 3], @[false, true, false]),
      newArray(@["a", "", "x\"y,z"], @[false, false, false]),
    )

  test "strings are quoted, nulls are not":
    check written(people()) == "\"id\",\"name\"\n1,\"a\"\n,\"\"\n3,\"x\"\"y,z\"\n"

  test "all write options are used":
    let opt = newWriteOptions(
      includeHeader = false, batchSize = 2, delimiter = ';', nullString = "NULL", eol = "\r\n"
    )
    check written(people(), opt) == "1;\"a\"\r\nNULL;\"\"\r\n3;\"x\"\"y,z\"\r\n"

  test "quoting styles":
    let table = newArrowTable(
      newSchema([newField[int32]("id"), newField[string]("name")]),
      newArray(@[1'i32]), newArray(@["a"]),
    )
    check written(table, newWriteOptions(quoting = cqNone)) == "\"id\",\"name\"\n1,a\n"
    check written(table, newWriteOptions(quoting = cqAllValid)) ==
      "\"id\",\"name\"\n\"1\",\"a\"\n"
    expect(OperationError):
      discard written(people(), newWriteOptions(quoting = cqNone))

  test "unsigned, small and floating point types keep their values":
    let table = newArrowTable(
      newSchema([
        newField[uint8]("a"), newField[uint16]("b"), newField[int8]("c"),
        newField[uint64]("d"), newField[float32]("e"), newField[bool]("f")
      ]),
      newArray(@[255'u8]), newArray(@[65535'u16]), newArray(@[-128'i8]),
      newArray(@[high(uint64)]), newArray(@[1.5'f32]), newArray(@[true]),
    )
    check written(table, newWriteOptions(includeHeader = false)) ==
      "255,65535,-128,18446744073709551615,1.5,true\n"

  test "dates and timestamps survive a round trip":
    let source = fixture / "source.csv"
    writeFile(source, "day,at\n2024-02-29,2024-02-29 12:34:56\n1969-12-31,1970-01-01 00:00:00\n")
    let table = readCSV(source)
    check $table.schema == "day: date32[day]\nat: timestamp[s]"
    let path = fixture / "copy.csv"
    writeCsv(path, table)
    check "2024-02-29,2024-02-29 12:34:56" in readFile(path)
    check readCSV(path) == table

  test "a type without a text form raises instead of writing blanks":
    let path = fixture / "nested.jsonl"
    writeFile(path, "{\"a\": [1, 2]}\n")
    expect(OperationError):
      discard written(readJSON(path))

  test "a null in a single column can be kept":
    let table = newArrowTable(
      newSchema([newField[int64]("a")]), newArray(@[1'i64, 2, 3], @[false, true, false])
    )
    let path = fixture / "single.csv"
    writeCsv(path, table)
    check readCSV(path, newCsvReadOptions(ignoreEmptyLines = some(false))) == table
    writeCsv(path, table, newWriteOptions(nullString = "NA"))
    check readCSV(path) == table

  test "empty table writes the header only":
    check written(people().slice(0, 0)) == "\"id\",\"name\"\n"

  test "a batch size below one raises":
    expect(ValueError):
      discard written(people(), newWriteOptions(batchSize = 0))

  test "record batch gives the same text as a table":
    let schema = newSchema([newField[int32]("id"), newField[string]("name")])
    let ids = newArray(@[1'i32, 2])
    let names = newArray(@["a", "b"])
    check written(newRecordBatch(schema, ids, names)) ==
      written(newArrowTable(schema, ids, names))

suite "CSV paths":

  var fixture: TestFixture

  setup:
    fixture = newTestFixture("test_io/csv_paths")

  teardown:
    fixture.cleanup()

  let table = newArrowTable(newSchema([newField[int64]("a")]), newArray(@[1'i64, 2]))

  test "special characters in a plain path are kept":
    var names = @["my file.csv", "a#b.csv", "50%20.csv", "é.csv"]
    when not defined(windows): # which doesn't allow `?` in file names
      names.add "what?.csv"
    for name in names:
      let path = fixture / name
      writeCsv(path, table)
      check fileExists(path)
      check readCSV(path) == table

  test "a file URI is percent-decoded":
    let path = fixture / "my file.csv"
    let uri = fileUri(fixture / "my%20file.csv")
    writeCsv(uri, table)
    check fileExists(path)
    check readCSV(uri) == table

  test "relative path":
    let old = getCurrentDir()
    let path = fixture / "rel.csv"
    setCurrentDir(path.parentDir)
    defer: setCurrentDir(old)
    writeCsv("rel.csv", table)
    check fileExists(path)
    check readCSV("rel.csv") == table

suite "CSV read options":

  var fixture: TestFixture

  setup:
    fixture = newTestFixture("test_io/csv_options")

  teardown:
    fixture.cleanup()

  proc source(fixture: TestFixture): string =
    result = fixture / "in.csv"
    writeFile(result, "a,b,c\n1,yes,x\n2,no,NA\n")

  test "schema selects columns in its own order":
    var options = newCsvReadOptions()
    options.addSchema(newSchema([newField[string]("c"), newField[int32]("a")]))
    let table = readCSV(source(fixture), options)
    check table.keys.toSeq == @["c", "a"]
    check table["a", int32][1] == 2'i32

  test "a schema column missing from the file raises KeyError":
    var options = newCsvReadOptions()
    options.addSchema(newSchema([newField[int32]("a"), newField[int32]("nope")]))
    expect(KeyError):
      discard readCSV(source(fixture), options)

  test "copied and moved options keep their schema":
    proc make(): CsvReadOptions =
      var options = newCsvReadOptions()
      options.addSchema(newSchema([newField[int64]("a")]))
      result = options
    var first = make()
    var second = first
    second.addSchema(newSchema([newField[int64]("a")]))
    first = second
    var moved = move(second)
    let holder = @[first, moved]
    for options in holder:
      check readCSV(source(fixture), options).keys.toSeq == @["a"]

  test "true, false and null values":
    let options = newCsvReadOptions(allowNullStrings = some(true))
    options.addTrueValue("yes")
    options.addFalseValue("no")
    options.setNullValues(["NA"])
    let table = readCSV(source(fixture), options)
    check table["b", bool][0]
    check not table["b", bool][1]
    check table["c", string].isNull(1)

  test "empty lists clear the setting":
    let options = newCsvReadOptions()
    options.setColumnNames(["x", "y", "z"])
    check options.getColumnNames == @["x", "y", "z"]
    options.setColumnNames([])
    check options.getColumnNames.len == 0
    options.setNullValues([])
    options.setTrueValues([])
    options.setFalseValues([])
    check readCSV(source(fixture), options).keys.toSeq == @["a", "b", "c"]

suite "Reading CSV from a stream":
  var fixture: TestFixture
  let table = newArrowTable(@[(id: 1'i32, name: "ada"), (id: 2'i32, name: "li\nnus")])

  setup:
    fixture = newTestFixture("test_csv_stream")

  teardown:
    fixture.cleanup()

  test "plain and seekable streams":
    let path = fixture / "plain.csv"
    writeCsv(path, table)
    let fs = newLocalFileSystem()
    with fs.openInputStream(path), stream:
      check @(readCSV(stream)["name", string]) == @["ada", "li\nnus"]
    with fs.openInputFile(path), stream:
      check readCSV(stream).nRows == 2

  test "gzip round trip":
    let path = fixture / "data.csv.gz"
    let fs = newLocalFileSystem()
    with fs.openCompressedOutputStream(path), stream:
      writeCsv(table, csv.newWriteOptions(), stream)
    check readFile(path)[0 .. 1] == "\x1f\x8b"
    with fs.openCompressedInputStream(path), stream:
      check @(readCSV(stream)["name", string]) == @["ada", "li\nnus"]

  test "options and schema apply":
    let path = fixture / "semi.csv"
    writeFile(path, "id;name\n1;ada\n")
    var options = newCsvReadOptions(delimiter = some(';'))
    options.addSchema(newSchema([newField[int32]("id")]))
    with newLocalFileSystem().openInputStream(path), stream:
      let got = readCSV(stream, options)
      check got.nColumns == 1
      check @(got["id", int32]) == @[1'i32]

  test "empty stream raises":
    let path = fixture / "empty.csv"
    writeFile(path, "")
    with newLocalFileSystem().openInputStream(path), stream:
      expect(OperationError):
        discard readCSV(stream)
