import std/[os, strutils]
import unittest2
import testfixture
import ../src/narrow

suite "Paths and file URIs":
  var fixture: TestFixture
  let table = newArrowTable(@[(id: 1'i32, name: "a"), (id: 2'i32, name: "b")])

  setup:
    fixture = newTestFixture("test_uri_paths")

  teardown:
    fixture.cleanup()

  proc roundTrips(target: string) =
    ## `target` is a path or URI without extension.
    writeCsv(target & ".csv", table)
    check readCSV(target & ".csv").nRows == 2
    writeTable(table, target & ".parquet")
    check readTable(target & ".parquet") == table
    writeFeatherFile(target & ".feather", table)
    check readFeatherFile(target & ".feather") == table
    writeIpcFile(target & ".arrow", table)
    check readIpcFile(target & ".arrow") == table
    writeIpcStream(target & ".arrows", table)
    check readIpcStream(target & ".arrows") == table

  test "path with special characters":
    createDir(fixture / "my dir#1")
    roundTrips(fixture / "my dir#1" / "data")
    check fileExists(fixture / "my dir#1" / "data.parquet")

  test "file URI with encoded characters":
    createDir(fixture / "my dir#1")
    let encoded = (fixture / "my dir%231" / "data").replace(" ", "%20")
    roundTrips(fileUri(encoded))
    for ext in ["csv", "parquet", "feather", "arrow", "arrows"]:
      check fileExists(fixture / "my dir#1" / "data." & ext)

  test "readJSON and newDataset take file URIs":
    writeFile(fixture / "data.json", "{\"id\":1}\n{\"id\":2}\n")
    check readJSON(fileUri(fixture / "data.json")).nRows == 2
    createDir(fixture / "set")
    writeTable(table, fixture / "set" / "part.parquet")
    check newDataset(fileUri(fixture / "set")).toTable() == table

  test "Windows drive letters":
    check resolveUri(r"C:\my data\a#1.csv").path == r"C:\my data\a#1.csv"
    when defined(windows):
      check resolveUri("file:///C:/my%20data/a.csv").path == "C:/my data/a.csv"
