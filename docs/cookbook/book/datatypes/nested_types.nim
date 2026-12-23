import nimib, nimibook
import ../cookbook_theme
import narrow
import std/options

nbInit(theme = useCookbook)

nbText: """
# Lists, Structs and Maps

Arrow has three composite types: a list is a variable-length array inside each
row, a struct is a fixed set of named fields per row, and a map is a set of
key-value pairs per row. This page builds each one with its builder, reads
values and nulls back, and puts list and map columns in a
[table](../basics/arrow_tables.html). Start with lists; maps and structs
work the same way.
"""

nbText: """
## Build a list array

`newListArrayBuilder[T]()` builds a list column. Call `builder.append()` once
for each row, then append that row's values to the builder returned by
`valueBuilder()`. `appendNull()` adds a null row instead.
"""

nbCodeInBlock:
  var builder = newListArrayBuilder[int32]()
  var values = builder.valueBuilder()
  builder.append()
  values.append(1'i32)
  values.append(2'i32)
  builder.append()
  values.append(3'i32)
  builder.appendNull()
  let lists = builder.finish()

  echo lists.len, " rows, ", lists.nNulls, " null"
  echo lists.toSeq

nbText: """
`toSeq` turns a null list into an empty seq, so `@[]` cannot tell the two
apart. The next recipe uses `isNull` and `tryGet`.

## Read lists and check for nulls

`valueAt(i)` returns the values of row `i` as a typed `Array[T]`.
`valueLength(i)` gives its length without creating the array. `tryGet(i)`
returns `none` for a null row or a bad index; `items` skips null rows.
"""

nbCodeInBlock:
  var builder = newListArrayBuilder[string]()
  var values = builder.valueBuilder()
  builder.append()
  values.append("nim")
  values.append("arrow")
  builder.appendNull()
  builder.append()
  values.append("parquet")
  let lists = builder.finish()

  echo lists.toSeq
  echo lists.isNull(1), " ", lists.valueLength(2)
  let first = lists.tryGet(0).get
  echo first.len, " ", first[0], " ", first[1]
  echo lists.tryGet(1).isNone

nbText: """
## Put a list column in a table

Declare the column with a `ListType` wrapping the item field, then build the
table. `newArrowTableFromArrays` expects `ptr GArrowArray` entries, so the
list pointer is cast for it.
"""

nbCodeInBlock:
  var builder = newListArrayBuilder[string]()
  var values = builder.valueBuilder()
  builder.append()
  values.append("read")
  values.append("write")
  builder.append()
  values.append("compute")
  let lists = builder.finish()

  let listType = newListType(newField[string]("item"))
  let schema = newSchema([newField("tasks", listType.toGADType())])
  let table = newArrowTableFromArrays(
    schema, @[cast[ptr GArrowArray](lists.toPtr)]
  )
  echo table.nRows, " rows, ", table["tasks"].len, " values"
  echo table.schema

nbText: """
## Build a map array

`newMapArrayBuilder[K, V]()` builds map rows. For each row, call
`builder.append()` and then append the matching key and value to
`keyBuilder()` and `itemBuilder()`. Maps can have null rows with
`appendNull()`.
"""

nbCodeInBlock:
  var builder = newMapArrayBuilder[string, int32]()
  var keys = builder.keyBuilder()
  var items = builder.itemBuilder()
  builder.append()
  keys.append("a")
  items.append(1'i32)
  keys.append("b")
  items.append(2'i32)
  builder.append()
  keys.append("c")
  items.append(3'i32)
  builder.appendNull()
  let maps = builder.finish()

  echo maps.len, " rows, ", maps.nNulls, " null"
  echo "keys: ", maps.keys.toSeq
  echo "values: ", maps.items.toSeq

nbText: """
`keys` and `items` return the flat key and value arrays for the whole column,
not one row's pairs. `$maps` prints the rows with their keys and values.
`maps.toSeq` skips null rows.

## Put a map column in a table

Use a `MapType` for the field and pass the map array to the table the same
way as a list column.
"""

nbCodeInBlock:
  var builder = newMapArrayBuilder[string, int32]()
  var keys = builder.keyBuilder()
  var items = builder.itemBuilder()
  builder.append()
  keys.append("apples")
  items.append(4'i32)
  builder.append()
  keys.append("pears")
  items.append(7'i32)
  let maps = builder.finish()

  let mapType = newMapType(newGType(string), newGType(int32))
  let schema = newSchema([newField("stock", mapType.toGADType())])
  let table = newArrowTableFromArrays(
    schema, @[cast[ptr GArrowArray](maps.toPtr)]
  )
  echo table.nRows, " rows, ", table["stock"].len, " maps"
  echo schema

nbText: """
## Build a struct array

A struct is a fixed list of named fields. `newStruct` takes the fields in
order. `newStructBuilder` creates one child builder per field by index, so
`fieldBuilder[T](builder, 0)` must match the first field's type. Call
`builder.append()` once per row.
"""

nbCodeInBlock:
  let structType = newStruct([
    newField[int32]("id"),
    newField[string]("name"),
  ])
  var builder = newStructBuilder(structType)
  var ids = fieldBuilder[int32](builder, 0)
  var names = fieldBuilder[string](builder, 1)
  builder.append()
  ids.append(1'i32)
  names.append("ada")
  builder.appendNull()
  builder.append()
  ids.append(2'i32)
  names.append("linus")
  let records = builder.finish()

  echo records.len, " rows, ", records.nNulls, " null"
  echo structType

nbText: """
## Read struct fields and rows

`getField[T](array, i)` returns field `i` as a typed array; the struct type's
`fields` list gives the names and types. Iterating a `StructArray` yields
only non-null rows, and a row reads a field by index or by name. Child
arrays keep a default value in the slot of a null row; the struct's validity
bitmap marks that row null.
"""

nbCodeInBlock:
  let structType = newStruct([
    newField[int32]("id"),
    newField[string]("name"),
  ])
  var builder = newStructBuilder(structType)
  var ids = fieldBuilder[int32](builder, 0)
  var names = fieldBuilder[string](builder, 1)
  builder.append()
  ids.append(1'i32)
  names.append("ada")
  builder.appendNull()
  builder.append()
  ids.append(2'i32)
  names.append("linus")
  let records = builder.finish()

  echo structType.hasField("name"), " ", structType.fieldIndex("name")
  echo "ids: ", getField[int32](records, 0).toSeq
  echo "names: ", getField[string](records, 1).toSeq
  for row in records:
    echo getField[int32](row, 0), " ", getField[string](row, "name")

nbSave
