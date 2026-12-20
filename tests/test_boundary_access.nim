## Element access, bulk appends and buffer views at the Nim/Arrow boundary:
## bounds checks, nulls surviving bulk copies, sliced arrays read through raw
## buffers, embedded NULs in strings, chunk lookup and memory-mapped reads.
import std/options
import unittest2
import testfixture
import ../src/narrow

suite "Array - bounds":
  test "index equal to len raises":
    let a = newArray(@[1'i32, 2, 3])
    check a[2] == 3
    expect(IndexDefect):
      discard a[3]
    expect(IndexDefect):
      discard a[-1]

  test "string index equal to len raises":
    let a = newArray(@["x", "y"])
    expect(IndexDefect):
      discard a[2]

  test "slice ending at len raises, last index is fine":
    let a = newArray(@[1'i32, 2, 3])
    check a[1 .. 2].toSeq == @[2'i32, 3]
    expect(IndexDefect):
      discard a[1 .. 3]

  test "isNull and isValid at len raise":
    let a = newArray(@[1'i32, 2])
    expect(IndexDefect):
      discard a.isNull(2)
    expect(IndexDefect):
      discard a.isValid(2)

suite "Array - buffer reads":
  test "items and toSeq over a sliced numeric array":
    let a = newArray(@[10'i64, 11, 12, 13, 14])
    let s = a[1 .. 3]
    var got: seq[int64]
    for v in s:
      got.add v
    check got == @[11'i64, 12, 13]
    check s.toSeq == got

  test "toOpenArray and rawValues view the values without copying":
    let a = newArray(@[1.5'f64, 2.5, 3.0])
    proc total(xs: openArray[float64]): float64 =
      for x in xs:
        result += x
    check total(a.toOpenArray) == 7.0
    check a.rawValues[1] == 2.5
    let s = a[1 .. 2]
    check total(s.toOpenArray) == 5.5

  test "items over a sliced bool array reads the right bits":
    let a = newArray(@[true, false, false, true, true, false, true, false, true, true])
    let s = a[3 .. 9]
    check s.toSeq == @[true, true, false, true, false, true, true]

  test "items over a sliced string array":
    let a = newArray(@["a", "", "ccc", "dd", "eeeee"])
    let s = a[1 .. 3]
    check s.toSeq == @["", "ccc", "dd"]
    var lens: seq[int]
    for v in s:
      lens.add v.len
    check lens == @[0, 3, 2]

suite "Strings - embedded NUL":
  test "append, [] and items keep bytes after a NUL":
    let b = newArrayBuilder[string]()
    b.append("a\0b")
    b.append("plain")
    let a = b.finish()
    check a[0] == "a\0b"
    check a[0].len == 3
    check a.toSeq == @["a\0b", "plain"]

  test "appendValues and newArray keep bytes after a NUL":
    let a = newArray(@["x\0y\0z", "ok"])
    check a.toSeq == @["x\0y\0z", "ok"]

  test "newArray with mask and an embedded NUL":
    let a = newArray(@["a\0b", "gone", "c"], [false, true, false])
    check a.nNulls == 1
    check a[0] == "a\0b"
    check a.isNull(1)

suite "Builders - bulk appends":
  test "appendValues(Array) keeps the source's nulls":
    let src = newArray(@[1'i32, 2, 3, 4], [false, true, false, true])
    let b = newArrayBuilder[int32]()
    b.appendValues(src)
    let dst = b.finish()
    check dst.nNulls == 2
    check dst.isNull(1) and dst.isNull(3)
    check dst[0] == 1 and dst[2] == 3

  test "appendValues(Array) from a slice keeps the right nulls":
    let src = newArray(@[1'i64, 2, 3, 4, 5], [true, false, false, true, false])
    let b = newArrayBuilder[int64]()
    b.appendValues(src[1 .. 4])
    let dst = b.finish()
    check dst.len == 4
    check dst.tryGet(0) == some(2'i64)
    check dst.tryGet(2) == none(int64)
    check dst.tryGet(3) == some(5'i64)

  test "appendValues(Array) for bool and string keeps nulls":
    let bools = newArray(@[true, false, true], [false, true, false])
    let bb = newArrayBuilder[bool]()
    bb.appendValues(bools)
    check bb.finish().nNulls == 1
    let strs = newArray(@["a", "b", "c"], [true, false, false])
    let sb = newArrayBuilder[string]()
    sb.appendValues(strs)
    let s = sb.finish()
    check s.isNull(0)
    check s[1] == "b"

  test "appendValues for every integer width":
    template roundTrip(T: typedesc) =
      let values = @[T(1), T(2), T(3)]
      let b = newArrayBuilder[T]()
      b.appendValues(values)
      check b.finish().toSeq == values
    roundTrip(int8)
    roundTrip(uint8)
    roundTrip(int16)
    roundTrip(uint16)
    roundTrip(int32)
    roundTrip(uint32)
    roundTrip(int64)
    roundTrip(uint64)

  test "newArray with mask marks nulls for numeric, bool and string":
    let ints = newArray(@[1'u16, 2, 3], [false, true, false])
    check ints.nNulls == 1 and ints.isNull(1) and ints[2] == 3
    let bools = newArray(@[true, true], [true, false])
    check bools.isNull(0) and bools[1]
    let strs = newArray(@["a", "b"], [false, true])
    check strs[0] == "a" and strs.isNull(1)

  test "newArray with a mask of the wrong length raises":
    expect(ValueError):
      discard newArray(@[1'i32, 2, 3], [false, true])

suite "ChunkedArray - random access":
  test "[] and isNull across chunks, including empty ones":
    let c0 = newArray(@[0'i32, 1, 2])
    let empty = newArray(newSeq[int32]())
    let c1 = newArray(@[3'i32, 4], [false, true])
    let c2 = newArray(@[5'i32])
    let ca = newChunkedArray([c0, empty, c1, empty, c2])
    check ca.len == 6
    for i in 0 ..< 6:
      if i != 4:
        check ca[i] == i.int32
    check ca.isNull(4)
    check not ca.isNull(5)
    expect(IndexDefect):
      discard ca[6]
    expect(IndexDefect):
      discard ca[-1]

  test "copies and typed views share the index":
    let ca = newChunkedArray([newArray(@[1'i64, 2]), newArray(@[3'i64])])
    let copy = ca
    check copy[2] == 3
    let typed = toTyped[int64](ca)
    check typed[1] == 2

suite "ArrowTable - cell access":
  test "isNull and tryGet across chunks":
    let a = newChunkedArray([newArray(@[1'i64, 2]), newArray(@[3'i64, 4], [true, false])])
    let b = newChunkedArray([newArray(@["w", "x"]), newArray(@["y", "z"])])
    let tbl = newArrowTable(
      newSchema([newField[int64]("a"), newField[string]("b")]), a, b
    )
    check tbl.isNull(2, 0)
    check not tbl.isNull(3, 0)
    check tbl.tryGet[:int64](3, 0) == some(4'i64)
    check tbl.tryGet[:int64](2, "a") == none(int64)
    check tbl.tryGet[:string](2, 1) == some("y")
    check tbl.tryGet[:int64](0, "missing") == none(int64)
    check tbl["a", int64][3] == tbl[0, int64][3]
    expect(IndexDefect):
      discard tbl.isNull(0, 2)

suite "RecordBatch - cell access":
  test "tryGet by index and name":
    let rb = newRecordBatch(
      newSchema([newField[int32]("n")]), newArray(@[1'i32, 2], [false, true])
    )
    check rb.tryGet[:int32](0, 0) == some(1'i32)
    check rb.tryGet[:int32](1, "n") == none(int32)
    check rb.tryGet[:int32](0, "missing") == none(int32)

suite "IPC and Feather - memory-mapped reads":
  var fixture: TestFixture

  setup:
    fixture = newTestFixture("test_io/mmap")

  teardown:
    fixture.cleanup()

  test "local file system is detected":
    check newFileSystem(fixture / "x.arrow").isLocal

  test "IPC file reads the same with and without memory mapping":
    let schema = newSchema([newField[int64]("id"), newField[string]("name")])
    let original = newArrowTable(
      schema, newArray(@[1'i64, 2, 3]), newArray(@["a", "b", "c"])
    )
    let uri = fixture / "mapped.arrow"
    writeIpcFile(uri, original)
    let fs = newFileSystem(uri)
    check newIpcFileReader(fs, uri).readAll() == original
    check newIpcFileReader(fs, uri, memoryMap = false).readAll() == original

  test "Feather file reads the same with and without memory mapping":
    let schema = newSchema([newField[int32]("n")])
    let original = newArrowTable(schema, newArray(@[7'i32, 8, 9]))
    let uri = fixture / "mapped.feather"
    writeFeatherFile(uri, original)
    let fs = newFileSystem(uri)
    check newFeatherReader(fs, uri).read() == original
    check newFeatherReader(fs, uri, memoryMap = false).read() == original
