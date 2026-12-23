import nimib, nimibook
import ../cookbook_theme
import narrow
import std/[options, sequtils, strutils]

nbInit(theme = useCookbook)

nbText: """
# Errors and Troubleshooting

The error type tells you where a failure came from: an Arrow C call, narrow's
type check, a name lookup, or Nim indexing. Keep the original message; the
Arrow messages name the exact operation and value that failed.

## Error types

| Error | Typical cause | First action |
| --- | --- | --- |
| `OperationError` | Arrow rejected a C call (cast, I/O, compute) | Read the full message |
| `TypeError` | Nim type `T` does not match the column's Arrow type | Check `dataType` and `nimTypeName` |
| `KeyError` | Field or column name not in the schema | List the schema field names |
| `IndexDefect` | Index below 0 or at least `len` | Check `len` or use `tryGet` |
| `ValueError` | Invalid argument, such as a duplicate field name | Fix the argument |
| Build error | `pkg-config` failed, version too old, mixed releases | See [Installation](installation.html) |
| Link or loader error | Library missing at build or run time | See the library section below |

Catch an error only where you can add context, recover, or record the
failure. Do not replace the Arrow message with a generic one.

## Catch a rejected cast

`OperationError` comes from Arrow. Here a string that is not a number cannot
be cast to `int32`; the message names the value and the target type. The
leading space in the raw message comes from the error wrapper, so it is
stripped for display.
"""

nbCodeInBlock:
  let values = newArray(@["1", "2", "x"])
  try:
    discard castTo[int32](values)
  except OperationError as e:
    echo "cast failed: ", e.msg.strip

nbText: """
The same error type covers file reads, compute calls, and other Arrow
operations. Read the message before changing the input.

## Catch a missing field

`KeyError` means a field or column name is not in the schema. Look it up
with `tryGetField` first when the name is not fixed.
"""

nbCodeInBlock:
  let schema = newSchema([
    newField[int32]("id"),
    newField[string]("name"),
  ])
  try:
    discard schema.getFieldByName("email")
  except KeyError as e:
    echo "lookup failed: ", e.msg
  echo "available: ",
    schema.ffields.mapIt(it.name).join(", ")

nbText: """
Table lookup by name raises the same error: `table["email"]` fails when the
column is absent. Check `table.schema` before reading a name from input.

## Catch a type mismatch

`TypeError` means the Nim type you asked for does not match the Arrow type
of the data. Casting an untyped column with `toTyped[T]` checks the type at
run time and reports both the Arrow and Nim type names.
"""

nbCodeInBlock:
  let schema = newSchema([
    newField[int32]("id"),
    newField[string]("name"),
  ])
  let table = newArrowTable(schema,
    newArray(@[1'i32, 2]),
    newArray(@["ada", "linus"]))
  try:
    discard toTyped[int32](table["name"])
  except TypeError as e:
    echo "type error: ", e.msg
  echo "column is ", table.schema["name"].dataType

nbText: """
Read the column with the matching Nim type (`string` here), or convert the
data with `castTo` first.

## Catch an out-of-bounds index

Indexing an array outside `0 ..< len` raises `IndexDefect`. It is a defect,
not a `CatchableError`, so catch it by name if you must; prefer checking
`len` or using `tryGet`, which returns `none` instead of raising.
"""

nbCodeInBlock:
  let values = newArray(@[10'i32, 20, 30])
  try:
    discard values[3]
  except IndexDefect as e:
    echo "index error: ", e.msg
  echo "len: ", values.len, " row 3 is none: ", values.tryGet(3).isNone

nbText: """
## Catch an invalid schema

`ValueError` covers invalid arguments checked by narrow itself. A schema
with two fields of the same name is rejected by `newSchema`. Creating an
array with a mask of a different length raises the same error type.
"""

nbCodeInBlock:
  try:
    discard newSchema([
      newField[int32]("id"),
      newField[string]("id"),
    ])
  except ValueError as e:
    echo "schema error: ", e.msg

  try:
    discard newArray(@[1'i32, 2], mask = [true])
  except ValueError as e:
    echo "mask error: ", e.msg

nbText: """
## Fix build and library errors

A build-time message from `pkg-config` means the Arrow packages were not
found, for example:

```text
narrow: `pkg-config --modversion arrow-glib arrow-dataset-glib parquet-glib`
failed: ... No package 'arrow-glib' found
```

Install the packages from [Installation](installation.html), or add their
`lib/pkgconfig` directory to `PKG_CONFIG_PATH`. If the version is too old,
the message starts with `narrow needs Arrow GLib >= 24.0.0,
found ...`; upgrade the packages. If the three Arrow modules come
from different releases, the build stops with `narrow: Arrow GLib libraries
come from different releases`; install them from one Arrow release.

A message about a different Arrow GLib release than the headers being
compiled against means `pkg-config` and the compiler include path point at
different installs; check `PKG_CONFIG_PATH` and `-d:narrowArrowVersion`.

A run-time loader error such as `error while loading shared libraries` means
the build linked but the loader cannot find the shared library. Add the
library directory to the loader path, or rebuild with `-d:narrowRpath`.
An `undefined symbol` message means the installed library is older than the
headers narrow was built against; upgrade both together.
"""

nbSave
