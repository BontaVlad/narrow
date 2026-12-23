import nimib, nimibook
import ../cookbook_theme
import narrow
import std/options

nbInit(theme = useCookbook)

nbText: """
# Schemas and Fields

A `Field` describes one column: its name and Arrow data type. A `Schema` is
an ordered list of fields that describes a table or record batch. Both are
immutable; every editing proc returns a new schema and leaves the original
alone. Start with the first recipes; later ones cover metadata, comparison,
and null slots.

## Define a schema

`newField[T](name)` maps the Nim type `T` to its Arrow type. Pass the fields
to `newSchema` in column order.
"""

nbCodeInBlock:
  let schema = newSchema([
    newField[int32]("id"),
    newField[string]("name"),
    newField[float64]("score"),
  ])
  echo schema
  echo schema.len, " fields"

nbText: """
## List columns and their types

Iterate a schema to read its fields. `field.dataType` is the Arrow type,
which prints as `int32`, `utf8`, `double`, and so on. The `nimTypeName` is
the Nim name narrow maps it to, and `isCompatible(T)` checks a Nim type
against it.
"""

nbCodeInBlock:
  let schema = newSchema([
    newField[int32]("id"),
    newField[string]("name"),
    newField[float64]("score"),
  ])
  for field in schema:
    echo field.name, ": ", field.dataType, " (", field.dataType.nimTypeName,
      ")"
  echo "name accepts string: ",
    schema["name"].dataType.isCompatible(string)

nbText: """
## Look up a field

Index a schema by name or position to get a `Field`. `getFieldIndex` returns
the position of a name. When the field may be missing, use `tryGetField`,
which returns `none(Field)` instead of raising.
"""

nbCodeInBlock:
  let schema = newSchema([
    newField[int32]("id"),
    newField[string]("name"),
  ])
  echo schema["name"]
  echo schema[0].name
  echo "name is at ", schema.getFieldIndex("name")
  echo "missing is none: ", schema.tryGetField("email").isNone

nbText: """
## Replace a field

`replaceField` returns a new schema with the field at that index swapped.
Use it to rename a column or change its type. The original schema keeps its
old field.
"""

nbCodeInBlock:
  let schema = newSchema([
    newField[int32]("id"),
    newField[string]("name"),
  ])
  let renamed = schema.replaceField(1, newField[string]("user_name"))
  let retyped = schema.replaceField(0, newField[int64]("id"))
  echo renamed
  echo retyped
  echo "original still has ", schema[1].name

nbText: """
## Add a column

`addField(i, field)` returns a new schema with the field inserted at index
`i`. Use `schema.len` to append at the end.
"""

nbCodeInBlock:
  let schema = newSchema([
    newField[int32]("id"),
    newField[string]("name"),
  ])
  let withScore = schema.addField(schema.len, newField[float64]("score"))
  let withFirst = schema.addField(0, newField[bool]("active"))
  echo withScore
  echo withFirst

nbText: """
## Remove a column

`removeField(i)` returns a new schema without the field at index `i`.
The original schema is not changed.
"""

nbCodeInBlock:
  let schema = newSchema([
    newField[int32]("id"),
    newField[string]("name"),
    newField[float64]("score"),
  ])
  let withoutName = schema.removeField(1)
  echo withoutName
  echo "before: ", schema.len, " after: ", withoutName.len

nbText: """
## Attach schema metadata

`withMetadata` returns a new schema carrying string key-value pairs.
`hasMetadata` reports whether any are present, `getMetadataValue` looks up
one key as an `Option[string]`, and `getMetadata` returns the whole table.
The original schema has no metadata.
"""

nbCodeInBlock:
  let schema = newSchema([newField[int32]("id")])
  let tagged = schema.withMetadata([("owner", "analytics")])
  echo "before: ", schema.hasMetadata, " after: ", tagged.hasMetadata
  echo tagged.getMetadataValue("owner").get("-")
  echo "missing: ", tagged.getMetadataValue("source").isNone
  echo "pairs: ", tagged.getMetadata.len

nbText: """
## Compare two schemas

`==` compares two schemas field by field: names, types, and order. Schema
metadata is ignored by `==`; compare `getMetadata` separately if you need it.
"""

nbCodeInBlock:
  let a = newSchema([newField[int32]("id"), newField[string]("name")])
  let b = newSchema([newField[int32]("id"), newField[string]("name")])
  let c = newSchema([newField[string]("name"), newField[int32]("id")])
  let tagged = a.withMetadata([("owner", "analytics")])
  echo "same: ", a == b
  echo "reordered: ", a == c
  echo "metadata only: ", a == tagged

nbText: """
## Check null slots

Arrow fields are nullable, and nulls are stored per array, not in the field
description; narrow's `Field` exposes no nullable flag. Build an array with a
mask (`true` marks a null), then ask `isNull`, count with `nNulls`, or use
`tryGet`, which returns `none` for both null and out-of-bounds indexes.
"""

nbCodeInBlock:
  let values = newArray(@[10'i32, 20, 30], mask = [false, true, false])
  echo values.isNull(0), " ", values.isNull(1), " nulls=", values.nNulls
  echo "row 0: ", values.tryGet(0).get(0)
  echo "row 1 is none: ", values.tryGet(1).isNone
  echo "row 9 is none: ", values.tryGet(9).isNone

nbText: """
A schema with two fields of the same name is rejected with `ValueError`.
See [Errors and Troubleshooting](troubleshooting.html) for that and other
error cases.
"""

nbSave
