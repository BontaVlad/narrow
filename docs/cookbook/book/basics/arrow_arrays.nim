import nimib, nimibook
import ../cookbook_theme
import narrow
import std/[options]

nbInit(theme = useCookbook)

nbText: """
# Arrays

An Arrow array is one column of values that all have the same type. This
page creates arrays from Nim sequences, reads and slices them, handles
missing values, and works with chunked arrays. Later recipes cover builders
and chunked columns; see [Tables](arrow_tables.html) next.
"""

nbText: """
## Create an array from a sequence

`newArray` turns a Nim sequence into a typed `Array[T]`. The Arrow type is
inferred from `T`: `int` becomes int64 and `float64` becomes double. `len`
gives the number of values.
"""

nbCodeInBlock:
  let prices = newArray(@[19.5, 4.25, 7.0])
  echo prices.len
  echo prices

nbText: """
## Read one element by index

`arr[i]` returns the value at zero-based index `i`. A negative index, or one
at or past `len`, raises `IndexDefect`.
"""

nbCodeInBlock:
  let temps = newArray(@[-3.5, 0.0, 4.25, 11.0])
  echo temps[0]
  echo temps[temps.len - 1]
  echo temps.len

nbText: """
## Iterate over an array or copy it to a seq

`for value in arr` reads values straight from the array buffers. `toSeq`, or
the `@` operator, copies the values into a new Nim sequence.
"""

nbCodeInBlock:
  let counts = newArray(@[4, 1, 7, 2])
  var total = 0
  for value in counts:
    total += value
  echo total
  let copy = counts.toSeq
  echo copy
  echo @counts

nbText: """
## Take a slice of an array

`arr[a..b]` returns a new array covering indices `a` through `b`, inclusive.
The slice is zero-copy: it shares the base array's buffers. Negative or
reversed bounds raise `IndexDefect`.
"""

nbCodeInBlock:
  let readings = newArray(@[10, 20, 30, 40, 50])
  let middle = readings[1..3]
  echo middle.len
  echo middle.toSeq
  echo readings.len

nbText: """
## Compare arrays

Between two arrays, `==` compares the type, the values, and the null flags.
An array also compares against a Nim sequence or `openArray` value by value.
"""

nbCodeInBlock:
  let a = newArray(@[1, 2, 3])
  let b = newArray(@[1, 2, 3])
  let c = newArray(@[1, 2, 4])
  echo a == b
  echo a == c
  echo a == @[1, 2, 3]

nbText: """
## Mark nulls with a mask

Pass a mask as the second argument to `newArray`. The mask has one entry per
value, and `true` marks a null. `nNulls` counts the nulls and `isNull` tests
one position. Note that `items` and `toSeq` do not check the mask; they copy
the raw value stored in each slot (here 20 and 40), so use `tryGet` for
nullable data.
"""

nbCodeInBlock:
  let values = @[10, 20, 30, 40]
  let mask = @[false, true, false, true]
  let readings = newArray(values, mask)
  echo readings.nNulls
  echo readings.isNull(1), " ", readings.isNull(0)
  echo readings.toSeq

nbText: """
## Read values with nulls safely

`tryGet[T](arr, i)` returns `some(value)` when the slot is valid and `none`
when it is null or out of range. Test it with `isSome` or `isNone`, or pass a
default value to `get`. Write the array as the first argument, not with dot
syntax after a generic bracket.
"""

nbCodeInBlock:
  let readings = newArray(@[10, 20, 30], [false, true, false])
  for i in 0 ..< readings.len:
    let value = tryGet[int](readings, i)
    echo i, ": ", value.get(-1)

nbText: """
## Build an array with a builder

`newArrayBuilder[T]()` appends values one at a time with `append`,
`appendNull`, or `appendValues`. `finish` returns the array and resets the
builder.
"""

nbCodeInBlock:
  var builder = newArrayBuilder[string]()
  builder.append("red")
  builder.appendNull()
  builder.appendValues(@["blue", "green"])
  let colors = builder.finish()
  echo colors.len, " rows, ", colors.nNulls, " null"
  for i in 0 ..< colors.len:
    echo i, ": ", tryGet[string](colors, i).get("missing")

nbText: """
## Work with a chunked array

A `ChunkedArray` holds one column as a list of arrays, called chunks. Tables
store every column this way, so a column can grow by adding chunks. `chunks`
iterates the chunks, `len` and indexing span all of them, and `combine`
merges them into one array.
"""

nbCodeInBlock:
  let parts = newChunkedArray([
    newArray(@[1, 2]),
    newArray(@[3, 4, 5]),
  ])
  echo parts.len, " rows in ", parts.nChunks, " chunks"
  for chunk in parts.chunks:
    echo chunk.len
  echo parts[2], " ", parts.combine.len
  echo @parts

nbText: """
## Slice a chunked array

`slice` on a chunked array takes a range of row indices and returns another
chunked array that shares the same data. Read it with indexing or `@`.
"""

nbCodeInBlock:
  let parts = newChunkedArray([
    newArray(@[1, 2]),
    newArray(@[3, 4, 5]),
  ])
  let cut = parts.slice(1..2)
  echo cut.len, " rows in ", cut.nChunks, " chunks"
  echo @cut

nbSave
