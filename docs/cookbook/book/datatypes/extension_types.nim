import nimib, nimibook
import ../cookbook_theme
import narrow
import std/strutils

nbInit(theme = useCookbook)

nbText: """
# UUIDs and Tensors

Arrow represents UUIDs and tensors as extension types: a standard storage
type plus an extension name that tells readers how to interpret it. This
page defines UUID columns, builds standalone tensors, and defines
fixed-shape tensor columns. Start with UUIDs; the tensor recipes build on the
same idea.
"""

nbText: """
## Define a UUID type

`newUUIDType()` creates Arrow's UUID extension type, which stores each value
as 16 bytes. `extensionName` returns its extension name and `toGADType`
turns it into a data type for a `Field`.
"""

nbCodeInBlock:
  let uuidType = newUUIDType()
  echo uuidType.extensionName
  let field = newField("id", uuidType.toGADType())
  echo field

nbText: """
## Build a UUID column

Store each UUID as a 16-byte `seq[byte]`. Arrow stores the bytes as-is and
prints the values as hex in the table output; the field type tells readers
they are UUIDs.
"""

nbCodeInBlock:
  proc uuidBytes(hex: string): seq[byte] =
    for i in countup(0, 30, 2):
      result.add(parseHexInt(hex[i .. i + 1]).byte)

  let ids = @[
    uuidBytes("00112233445566778899aabbccddeeff"),
    uuidBytes("ffeeddccbbaa99887766554433221100"),
  ]
  let schema = newSchema([newField("id", newUUIDType().toGADType())])
  let table = newArrowTable(schema, newArray(ids))
  echo table.nRows, " UUIDs"
  echo $table

nbText: """
## Read a UUID column back

Read the column with `table["id", seq[byte]]` to get a typed chunked array
of 16-byte values. Indexing it yields a `seq[byte]` per row.
"""

nbCodeInBlock:
  proc uuidBytes(hex: string): seq[byte] =
    for i in countup(0, 30, 2):
      result.add(parseHexInt(hex[i .. i + 1]).byte)

  let ids = @[
    uuidBytes("00112233445566778899aabbccddeeff"),
    uuidBytes("ffeeddccbbaa99887766554433221100"),
  ]
  let schema = newSchema([newField("id", newUUIDType().toGADType())])
  let table = newArrowTable(schema, newArray(ids))

  let column = table["id", seq[byte]]
  echo column.len, " UUIDs, ", column[0].len, " bytes each"
  echo column[0][0], " .. ", column[1][0]

nbText: """
## Create a tensor

A `Tensor` is a typed buffer plus a shape. `newBuffer` copies the bytes, and
`newTensor` takes the element type, buffer, and shape in element counts.
Unlike a column, a tensor is a standalone value, not an array of rows.
"""

nbCodeInBlock:
  var values = @[1'f64, 2.0, 3.0, 4.0, 5.0, 6.0]
  let data = newBuffer(
    unsafeAddr values[0], values.len.int64 * sizeof(float64)
  )
  let tensor = newTensor(newGType(float64), data, [2'i64, 3])
  echo tensor.nDimensions, " dims, shape ", tensor.shape
  echo tensor.size, " values of ", tensor.valueDataType

nbText: """
## Name tensor dimensions

Pass `dimNames` when each dimension has a meaning. Read them back by index
with `dimensionName(i)`; an out-of-range index raises `IndexDefect`.
"""

nbCodeInBlock:
  var values = @[1'f64, 2.0, 3.0, 4.0, 5.0, 6.0]
  let data = newBuffer(
    unsafeAddr values[0], values.len.int64 * sizeof(float64)
  )
  let tensor = newTensor(
    newGType(float64), data, [2'i64, 3], dimNames = ["rows", "cols"]
  )
  echo tensor.shape
  echo tensor.dimensionName(0), " x ", tensor.dimensionName(1)

nbText: """
## Check tensor strides and memory layout

`strides` are the byte steps between elements along each dimension. They are
in bytes, not elements: a row-major 2 x 3 `float64` tensor has strides
`24` and `8`. `isRowMajor` and `isContiguous` test the layout, and the
buffer is the backing memory.
"""

nbCodeInBlock:
  var values = @[1'f64, 2.0, 3.0, 4.0, 5.0, 6.0]
  let data = newBuffer(
    unsafeAddr values[0], values.len.int64 * sizeof(float64)
  )
  let tensor = newTensor(newGType(float64), data, [2'i64, 3])
  echo "strides: ", tensor.strides, " bytes"
  echo tensor.isRowMajor, " ", tensor.isContiguous
  echo tensor.buffer.dataSize, " bytes"

nbText: """
## Define a fixed-shape tensor type

`newFixedShapeTensorType` defines a tensor extension type with a fixed shape
and element type. Every value in a column of that type has the same shape.
Convert it with `toGADType` and use it for a field like any other type.
"""

nbCodeInBlock:
  let tensorType = newFixedShapeTensorType(
    newGType(float64), [3'i64, 224, 224]
  )
  echo tensorType.extensionName, " ", tensorType.shape
  let field = newField("image", tensorType.toGADType())
  echo field

nbText: """
## Describe permutation and dimension names

A fixed-shape tensor type can carry a permutation of its dimensions and
names for each dimension. `permutation` and `dimNames` read the metadata
back.
"""

nbCodeInBlock:
  let tensorType = newFixedShapeTensorType(
    newGType(float64),
    [3'i64, 224, 224],
    permutation = [2'i64, 0, 1],
    dimNames = @["channels", "height", "width"],
  )
  echo tensorType.shape
  echo tensorType.permutation
  echo tensorType.dimNames

nbSave
