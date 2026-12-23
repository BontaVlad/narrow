import nimib, nimibook
import ../cookbook_theme
import narrow

nbInit(theme = useCookbook)

nbText: """
# Dictionaries, Run-Ends and Unions

Some columns repeat the same value many times or mix values of different
types. Arrow encodes those cases as composite types: dictionary encoding
stores each distinct value once plus integer indices, run-end encoding stores
runs of equal values as end positions, and a union stores several child
arrays in one column. Dictionaries are the most common; start there.
"""

nbText: """
## Encode repeated values as a dictionary

A `DictionaryArray` pairs an `Array[T]` of indices with an `Array[U]` of
distinct values. The index type and value type go into a
`DictionaryDataType`. Both `indices` and `dictionary` return raw array
pointers; wrap them with `newArray[T]` to read values in Nim.
"""

nbCodeInBlock:
  let indices = newArray(@[0'i32, 1, 0, 1, 2])
  let dictionary = newArray(@["red", "green", "blue"])
  let dataType = newDictionaryDataType(newGType(int32), newGType(string))
  let tags = newDictionaryArray(dataType, indices, dictionary)

  echo tags.len, " rows"
  echo "dictionary: ", newArray[string](tags.dictionary).toSeq
  echo "indices: ", newArray[int32](tags.indices).toSeq

nbText: """
Each index is a zero-based position in the dictionary. A null entry is a
null index; see the next recipes.

## Mark a dictionary as ordered

Pass `ordered = true` when the dictionary order is the sort order of the
values, not the numeric order of the indices. `isOrdered` reads the flag
back; it defaults to `false`.
"""

nbCodeInBlock:
  let unordered = newDictionaryDataType(newGType(int32), newGType(string))
  let ordered = newDictionaryDataType(
    newGType(int32), newGType(string), ordered = true
  )
  echo "unordered: ", unordered.isOrdered
  echo "ordered: ", ordered.isOrdered

nbText: """
## Store null dictionary entries

Give the indices array a mask, the same as for a plain array: `true` in the
mask marks a null row. `isNull(i)` tests a row; the dictionary itself holds
no nulls.
"""

nbCodeInBlock:
  let indices = newArray(
    @[0'i32, 1, 0],
    @[false, false, true],
  )
  let dictionary = newArray(@["red", "green"])
  let dataType = newDictionaryDataType(newGType(int32), newGType(string))
  let tags = newDictionaryArray(dataType, indices, dictionary)

  let decoded = newArray[string](tags.dictionary)
  let positions = newArray[int32](tags.indices)
  for i in 0 ..< tags.len:
    if tags.isNull(i):
      echo i, ": null"
    else:
      echo i, ": ", decoded[positions[i]]

nbText: """
## Run-end encode repeated values

When a column has long runs of the same value, a `RunEndEncodedArray` stores
one value and one run end per run instead of one value per row. Run ends are
exclusive positions: a run end of `3` covers logical rows 0, 1 and 2. The
logical length must equal the last run end.
"""

nbCodeInBlock:
  let runEnds = newArray(@[3'i32, 5, 7])
  let values = newArray(@["new", "paid", "shipped"])
  let dataType = newRunEndEncodedDataType(newGType(int32), newGType(string))
  let status = newRunEndEncodedArray(dataType, 7, runEnds, values)

  echo status.len, " rows in ", status.findPhysicalLength, " runs"
  echo "run ends: ", newArray[int32](status.runEnds).toSeq
  echo "values: ", newArray[string](status.values).toSeq

nbText: """
## Decode a run-end array

`decode` expands the runs into a normal array with one value per logical
row. It returns a raw array pointer, so wrap it with `newArray[T]`. The
result has the logical length, not the number of runs.
"""

nbCodeInBlock:
  let runEnds = newArray(@[3'i32, 5, 7])
  let values = newArray(@["new", "paid", "shipped"])
  let dataType = newRunEndEncodedDataType(newGType(int32), newGType(string))
  let status = newRunEndEncodedArray(dataType, 7, runEnds, values)

  let expanded = newArray[string](status.decode)
  echo expanded.len, " rows"
  echo expanded.toSeq

nbText: """
## Store mixed types in a sparse union

A union has child fields of different types, each with an `int8` type code.
A type id per row picks which child holds that row's value. In a
`SparseUnionArray`, every child array has one slot for every row; slots not
selected by the type id are placeholders.
"""

nbCodeInBlock:
  let numField = newField[int32]("num")
  let txtField = newField[string]("txt")
  var codes = [0'i8, 1'i8]
  let typeIds = newArray(@[0'i8, 1, 0])
  let nums = newArray(@[10'i32, 0, 30])
  let texts = newArray(@["", "two", ""])
  let dataType = newSparseUnionDataType(
    [numField.toPtr, txtField.toPtr], addr codes[0], codes.len
  )
  let union = newSparseUnionArray(
    dataType,
    cast[ptr GArrowInt8Array](typeIds.toPtr),
    [nums.toPtr, texts.toPtr],
  )
  echo union.len, " rows"
  echo $union

nbText: """
## Store mixed types in a dense union

A `DenseUnionArray` also picks a child by type id, but each child stores
only the values that are actually used. A per-row offset points into the
selected child. Use it when each child is used by only some rows, so storing
only the used values saves space.
"""

nbCodeInBlock:
  let numField = newField[int32]("num")
  let txtField = newField[string]("txt")
  var codes = [0'i8, 1'i8]
  let typeIds = newArray(@[0'i8, 1, 0])
  let offsets = newArray(@[0'i32, 0, 1])
  let nums = newArray(@[10'i32, 30])
  let texts = newArray(@["two"])
  let dataType = newDenseUnionDataType(
    [numField.toPtr, txtField.toPtr], addr codes[0], codes.len
  )
  let union = newDenseUnionArray(
    dataType,
    cast[ptr GArrowInt8Array](typeIds.toPtr),
    cast[ptr GArrowInt32Array](offsets.toPtr),
    [nums.toPtr, texts.toPtr],
  )
  echo union.len, " rows"
  echo "offset of row 2: ", union.getValueOffset(2)
  echo $union

nbText: """
The union constructors take raw child pointers and type-code arrays, so
passing several arrays uses `toPtr` and `cast`; see
[Lists, Structs and Maps](nested_types.html) for the typed builders.
"""

nbSave
