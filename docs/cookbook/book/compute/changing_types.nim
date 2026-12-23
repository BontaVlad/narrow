import nimib, nimibook
import ../cookbook_theme
import narrow

nbInit(theme = useCookbook)

nbText: """
# Changing Types

`castTo` produces a new array with a different Arrow data type, and `castTable`
applies casts to chosen columns of a table. Arrow refuses conversions that
overflow or drop a fractional part unless you allow them explicitly. Start with
ordinary number and string conversions; the later recipes show the safety
checks and how to turn them off.

## Convert numbers between types

The typed overload `castTo[T]` returns `Array[T]` with `T`'s Arrow type.
Widening int32 to int64 or float64 keeps every value.
"""

nbCodeInBlock:
  let counts = newArray(@[3'i32, 1, 2])
  echo castTo[int64](counts).toSeq
  echo castTo[float64](counts).toSeq

nbText: """
## Convert strings to numbers and back

Casting a string column to a number parses each value; casting a number column
to `string` formats each value. A value that does not parse raises
`OperationError`.
"""

nbCodeInBlock:
  let labels = newArray(@["42", "-5"])
  echo castTo[int32](labels).toSeq
  echo castTo[string](newArray(@[7'i32, 8])).toSeq
  try:
    discard castTo[int32](newArray(@["abc"]))
  except OperationError as e:
    echo e.msg

nbText: """
## Cast one column of a table

`castTable` takes `(column name, target type)` pairs. Columns you do not list
pass through unchanged, and the result schema has the new types.
"""

nbCodeInBlock:
  let table = newArrowTable(
    newSchema([
      newField[string]("id"),
      newField[int32]("qty"),
      newField[bool]("active")]),
    newArray(@["1", "2"]),
    newArray(@[5'i32, 8]),
    newArray(@[true, false]))
  let casted = castTable(table, [
    ("id", newGType(int32)),
    ("qty", newGType(float64))])
  for f in casted.schema.ffields:
    echo f.name, ": ", f.dataType
  for i in 0 ..< casted.nRows:
    echo casted["id", int32][i], " ",
      casted["qty", float64][i], " ",
      casted["active", bool][i]

nbText: """
## See which casts are refused

By default Arrow rejects an integer that does not fit the target width and a
float with a fractional part going to an integer. Both raise `OperationError`
naming the offending value and the target type.
"""

nbCodeInBlock:
  try:
    discard castTo[int8](newArray(@[300'i32]))
  except OperationError as e:
    echo e.msg
  try:
    discard castTo[int32](newArray(@[1.7'f64]))
  except OperationError as e:
    echo e.msg

nbText: """
## Allow overflow and truncation on purpose

Set `allowIntOverflow` to keep the low bits instead of raising, and
`allowFloatTruncate` to drop the fractional part (truncating toward zero).
"""

nbCodeInBlock:
  var intOpts = newCastOptions()
  intOpts.allowIntOverflow = true
  echo castTo[int8](newArray(@[300'i32]), intOpts).toSeq
  var floatOpts = newCastOptions()
  floatOpts.allowFloatTruncate = true
  echo castTo[int32](newArray(@[1.7'f64, 2.9]), floatOpts).toSeq

nbText: """
## Watch for lost precision

Going from `float64` to `float32` silently rounds to the nearest representable
value; there is no error and no option for it. Integer to floating point is
stricter: values outside the float's exact integer range raise
`OperationError`, and `allowIntOverflow` does not change that.
"""

nbCodeInBlock:
  let exact = newArray(@[16777217'i32])
  try:
    discard castTo[float32](exact)
  except OperationError:
    echo "integer outside float32's exact range is refused"
  let rounded = castTo[float32](newArray(@[1.2345678901234567'f64]))
  echo rounded[0], " ", rounded[0].float64

nbText: """
## Cast every chunk of a column

A `ChunkedArray` is a column split into chunks. `castChunks` casts the whole
column and returns an untyped `ChunkedArray`; use `toTyped[T]` to get the typed
view back.
"""

nbCodeInBlock:
  let chunks = newChunkedArray([newArray(@[1'i32, 2]), newArray(@[3'i32])])
  let casted = toTyped[int64](castChunks(chunks, newGType(int64)))
  echo casted.len
  for v in casted:
    echo v

nbSave
