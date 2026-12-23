import nimib, nimibook
import ../cookbook_theme
import narrow
import std/options

nbInit(theme = useCookbook)

nbText: """
# Fast Element Access

An `Array[T]` is a contiguous Arrow values buffer plus a validity bitmap.
This chapter goes from the safe, convenient accessors to the direct ones.
The rules that matter at every level: a null slot holds an unspecified
value in the buffer, and pointers and `openArray` views into an array are
valid only while the array data is alive.
"""

nbText: """
## Index a single value

`arr[i]` returns the element at index `i` and raises `IndexDefect` if `i` is
negative or `>= arr.len`. It reads the value slot without checking the
validity bitmap. For nullable data use `tryGet`, which returns
`none(T)` for an out-of-range index or a null slot.
"""

nbCodeInBlock:
  let temps = newArray(@[12'i32, 15, 9, 21])
  echo temps.len, " values: ", temps[0], ", ",
    temps[temps.len - 1]
  echo "out of range is none: ", temps.tryGet(4).isNone

nbText: """
## Loop over values with items

`for v in arr` (the `items` iterator) yields each value. For numeric, bool
and string arrays it reads from the array's buffers instead of calling `[]`
per element. It does not check the validity bitmap, so use it on data
without nulls or check `isValid` separately. String items copy each string
into a new Nim string.
"""

nbCodeInBlock:
  let scores = newArray(@[4'i32, 8, 15, 16, 23, 42])
  var total = 0'i32
  for score in scores:
    total += score
  echo "total: ", total
  let names = newArray(@["ada", "linus"])
  var joined = ""
  for name in names:
    joined.add(name)
  echo joined

nbText: """
## Handle nulls

An array built with a mask has a validity bitmap; `true` in the mask marks
a null. `nNulls` counts them, `isValid`/`isNull` test one position, and
`tryGet` returns `some(value)` only for a valid position. `[]` and `items`
skip these checks, so never read a null slot's value.
"""

nbCodeInBlock:
  let values = newArray(@[10'i32, 0, 30], @[false, true, false])
  echo values.nNulls, " null of ", values.len
  echo "slot 1 valid: ", values.isValid(1)
  echo "tryGet(1) is none: ", values.tryGet(1).isNone
  echo "tryGet(0): ", values.tryGet(0).get

nbText: """
## Pass values as an openArray

`toOpenArray(arr)` is a zero-copy `openArray[T]` view of a numeric array's
values, with the array's offset already applied. Pass it to any proc that
takes `openArray[T]`. It is a template that wraps `toOpenArray(rawValues(arr),
0, arr.len - 1)`: it evaluates `arr` more than once, so pass a variable, not
a call. It works for numeric types only, not bool or string, and shares the
lifetime and null rules of `rawValues`.
"""

nbCodeInBlock:
  proc sum(xs: openArray[int32]): int32 =
    for x in xs:
      result += x

  var amounts = newArray(@[5'i32, 10, 15, 20])
  echo sum(amounts.toOpenArray), " ", amounts.toOpenArray[0]

nbText: """
## Read the raw values pointer

`rawValues(arr)` returns a `ptr UncheckedArray[T]` to the values buffer with
the offset applied. It is for numeric arrays only, may be nil when the array
is empty, and is valid only while the array (or another reference to the
same array) is alive. Null slots hold unspecified values: check `isValid`
or the null bitmap before trusting a slot.
"""

nbCodeInBlock:
  let bytes = newArray(@[3'i32, 7, 11, 15])
  let p = bytes.rawValues
  var total = 0'i32
  for i in 0 ..< bytes.len:
    total += p[i]
  echo "first: ", p[0], ", last: ", p[bytes.len - 1]
  echo "total: ", total

nbText: """
## Read the buffers

Every array is built from buffers. `valuesBuffer(arr)` returns the values
data as a `GBuffer`; `dataPointer` is a read-only pointer valid only while
the buffer lives, and `dataSize` is its size in bytes. `nullBitmap(arr)`
returns the validity buffer; when an array has no nulls its data pointer is
nil. In the bitmap, bit `i and 7` of byte `i shr 3` is 1 for a valid slot
and 0 for a null.

A sliced array shares its parent's buffers, so both buffers still start at
the parent's first element. For slices use `rawValues`, `isValid` or `[]`,
which add the slice's offset for you.
"""

nbCodeInBlock:
  let values = newArray(@[10'i32, 0, 30], @[false, true, true])
  let buf = values.valuesBuffer
  let raw = cast[ptr UncheckedArray[int32]](buf.dataPointer)
  echo buf.dataSize == values.len * sizeof(int32), " ", raw[0]
  let plain = newArray(@[1'i32, 2])
  echo "no nulls has nil bitmap: ",
    plain.nullBitmap.dataPointer.isNil
  let bits = cast[ptr UncheckedArray[uint8]](
    values.nullBitmap.dataPointer)
  echo ((bits[0] shr 0) and 1) != 0, " ",
    ((bits[0] shr 1) and 1) != 0

nbText: """
## Access a chunked column

A table column is a `ChunkedArray`: one or more `Array` chunks. `column[i]`
finds the chunk by binary search over a lookup index built on first use;
`chunks` yields each `Array`; `combine` merges all chunks into one
contiguous `Array` so you can call `rawValues` or `toOpenArray` on the whole
column. `@column` copies all values into a Nim seq, one chunk at a time.
"""

nbCodeInBlock:
  let col1 = newArray(@[1'i32, 2])
  let col2 = newArray(@[3'i32, 4, 5])
  let column = newChunkedArray([col1, col2])
  echo column.len, " rows in ", column.nChunks, " chunks"
  echo column[0], " ", column[4]
  for chunk in column.chunks:
    echo "chunk: ", chunk.len
  let combined = column.combine
  echo combined.len, " combined, first ", combined.rawValues[0]

nbSave
