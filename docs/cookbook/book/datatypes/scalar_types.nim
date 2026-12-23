import nimib, nimibook
import ../cookbook_theme
import narrow
import std/[options, strutils]

nbInit(theme = useCookbook)

nbText: """
# Numbers, Strings and Binary

Arrow stores simple values in typed, immutable arrays. Each Nim element type
maps to one Arrow type, and narrow picks that Arrow type when you create an
array. This chapter shows the common types first, then the larger and
special-purpose ones.

| Nim type | Arrow type |
|----------|------------|
| `bool` | boolean |
| `int8` .. `int64`, `uint8` .. `uint64` | int8 .. int64, uint8 .. uint64 |
| `int` | int64 |
| `float32` | float (32-bit) |
| `float64` | double |
| `HalfFloat` | halffloat (16-bit) |
| `string` | utf8 |
| `seq[byte]` | binary |

Dates and decimals have their own pages: [Dates, Times and
Durations](temporal_types.html) and [Decimals](decimal_types.html).

## Create an array from a Nim sequence

`newArray` copies a sequence into an immutable Arrow array. The element type
of the sequence (`int32`, `float64`, `string`, and so on) picks the Arrow
type, which `dataType` reports.
"""

nbCodeInBlock:
  let ids = newArray(@[1'i32, 2'i32, 3'i32])
  let prices = newArray(@[9.99'f64, 4.50'f64])
  let names = newArray(@["ada", "linus"])
  echo ids.len, " ", ids[0], " type=", ids.dataType
  echo prices[1], " type=", prices.dataType
  echo names[1], " type=", names.dataType

nbText: """
Use `int64` (or Nim `int`, which maps to int64) for counts and IDs, and
matching widths when reading an existing file so its schema is preserved.

## Build an array with a builder

For data that arrives in pieces, create an `ArrayBuilder[T]`, `append` values,
and call `finish` once. `finish` resets the builder and returns the array.
"""

nbCodeInBlock:
  var builder = newArrayBuilder[int64]()
  builder.append(10'i64)
  builder.appendValues(@[20'i64, 30'i64])
  builder.appendNull()
  let values = builder.finish()
  echo values.len, " values: ", values[0], " ", values[1], " ", values[2]
  echo "last is null: ", values.isNull(3)

nbText: """
`appendValues` copies a whole sequence in one call and is much faster than a
loop of `append` calls.

## Keep nulls with a mask

Pass a mask to `newArray` to mark missing values. `true` in the mask marks a
null, the opposite of what you might expect. Check with `isNull`, `nNulls`,
or `tryGet` (which returns `Option[T]`).
"""

nbCodeInBlock:
  let names = newArray(@["ada", "", "linus"], [false, true, false])
  echo names.len, " names, ", names.nNulls, " null"
  echo names[0], " ", names.isNull(1), " ", names.tryGet(1).isNone
  echo names.tryGet(2)

nbText: """
Reading a null with `[]` gives whatever the buffer holds; test `isNull`
first, or use `tryGet`.

## Store raw bytes

A `seq[byte]` maps to Arrow binary, for payloads that are not text such as
hashes or small images. Indexing returns a `seq[byte]`.
"""

nbCodeInBlock:
  let hash1 = @[0xde'u8, 0xad'u8, 0xbe'u8, 0xef'u8]
  let hash2 = @[0x00'u8, 0x01'u8]
  let payloads = newArray(@[hash1, hash2])
  echo payloads.len, " payloads, type=", payloads.dataType
  echo payloads[0]
  echo $payloads

nbText: """
`$` prints the array in Arrow's text form, with binary values in hex.

## Use large strings for big data

Regular string and binary arrays use 32-bit offsets, so one array can hold
about 2 GB. `LargeStringArrayBuilder` and `LargeBinaryArrayBuilder` use 64-bit
offsets when a single array can exceed that.
"""

nbCodeInBlock:
  var builder = newLargeStringArrayBuilder()
  builder.append("alpha")
  builder.append("beta")
  let words = builder.finish()
  echo words.len, " words: ", words[0], ", ", words[1]
  echo @words

nbText: """
Large arrays have their own type (`LargeStringArray`) rather than
`Array[string]`, because their buffers hold 64-bit offsets.

## Store fixed-size binary

For values with a fixed width, such as 16-byte UUIDs without the UUID
extension, use `FixedSizeBinaryArrayBuilder`. The width is set once, and
each appended value is stored in that many bytes.
"""

nbCodeInBlock:
  var builder = newFixedSizeBinaryArrayBuilder(4)
  builder.append(@[1'u8, 2'u8, 3'u8, 4'u8])
  builder.appendNull()
  let values = builder.finish()
  echo values.len, " values, width=", values.byteWidth
  echo values[0], " null second: ", values.isNull(1)
  echo $values

nbText: """
`byteWidth` returns the number of bytes in each value.

## Store half-precision floats

Arrow's 16-bit float has no Nim built-in type, so narrow provides `HalfFloat`,
a distinct `uint16` holding the IEEE 754 bit pattern. Read bits directly, or
create from bit patterns with `HalfFloat(0x3c00'u16)` (1.0).
"""

nbCodeInBlock:
  var builder = newHalfFloatArrayBuilder()
  builder.append(HalfFloat(0x3c00'u16)) # 1.0
  builder.append(HalfFloat(0x4000'u16)) # 2.0
  let values = builder.finish()
  echo values.len, " values, first bits=0x", values[0].uint16.toHex(4)
  echo $values

nbText: """
`echo $values` shows the decoded numbers, 1 and 2.

## Make an all-null array

Some schemas need a column of one type with no values yet. `newNullArray(n)`
creates Arrow's null type with `n` rows; every element `isNull`. A builder
can append nulls in batches with `appendNulls`.
"""

nbCodeInBlock:
  let empty = newNullArray(3)
  echo empty.len, " rows, first null: ", empty.isNull(0)
  var builder = newNullArrayBuilder()
  builder.appendNulls(2)
  builder.appendNull()
  let built = builder.finish()
  echo built.len, " rows, ", $built

nbSave
