import nimib, nimibook
import ../cookbook_theme
import narrow
import std/[options]

nbInit(theme = useCookbook)

nbText: """
# Joins

`joinTables` joins two tables with Arrow's hash join engine. Pick a `JoinType`
from `jtInner`, `jtLeftOuter`, `jtRightOuter`, `jtFullOuter`, `jtLeftSemi`,
`jtRightSemi`, `jtLeftAnti` and `jtRightAnti`, then name the key column on each
side. Outer and inner joins keep columns from both sides; semi and anti joins
keep only the left or right side's columns. Sort the result before printing if
you want a fixed row order.

## Join two tables on one key

`jtInner` keeps only rows whose keys match on both sides. Here left and right
are joined on `id`; left-only row 1 and right-only row 4 disappear.
"""

nbCodeInBlock:
  let left = newArrowTable(
    newSchema([newField[int32]("id"), newField[string]("name")]),
    newArray(@[1'i32, 2, 3]), newArray(@["ada", "bob", "cy"]))
  let right = newArrowTable(
    newSchema([newField[int32]("id"), newField[string]("team")]),
    newArray(@[2'i32, 3, 4]), newArray(@["red", "blue", "green"]))
  let joined = joinTables(left, right, jtInner, ["id"], ["id"])
  echo joined.nColumns, " columns"
  let ordered = joined.sortBy([("name", Ascending)])
  for i in 0 ..< ordered.nRows:
    echo ordered[1, string][i], " ", ordered[3, string][i]

nbText: """
## Keep every left row

`jtLeftOuter` keeps all left rows. A left row with no match gets nulls in every
right column; they are still present in the result, so read them by position
and use `tryGet` to see the null.
"""

nbCodeInBlock:
  let left = newArrowTable(
    newSchema([newField[int32]("id"), newField[string]("name")]),
    newArray(@[1'i32, 2, 3]), newArray(@["ada", "bob", "cy"]))
  let right = newArrowTable(
    newSchema([newField[int32]("id"), newField[string]("team")]),
    newArray(@[2'i32, 3, 4]), newArray(@["red", "blue", "green"]))
  let joined = joinTables(left, right, jtLeftOuter, ["id"], ["id"])
  let ordered = joined.sortBy([("name", Ascending)])
  for i in 0 ..< ordered.nRows:
    echo ordered[1, string][i], " ", ordered[3, string].tryGet(i)

nbText: """
## Keep every right row

`jtRightOuter` is the mirror image: every right row survives, and unmatched
right rows have nulls in the left columns.
"""

nbCodeInBlock:
  let left = newArrowTable(
    newSchema([newField[int32]("id"), newField[string]("name")]),
    newArray(@[1'i32, 2, 3]), newArray(@["ada", "bob", "cy"]))
  let right = newArrowTable(
    newSchema([newField[int32]("id"), newField[string]("team")]),
    newArray(@[2'i32, 3, 4]), newArray(@["red", "blue", "green"]))
  let joined = joinTables(left, right, jtRightOuter, ["id"], ["id"])
  let ordered = joined.sortBy([("team", Ascending)])
  for i in 0 ..< ordered.nRows:
    echo ordered[1, string].tryGet(i), " ", ordered[3, string][i]

nbText: """
## Keep unmatched rows from both tables

`jtFullOuter` keeps every row from both sides. Either side's columns can be
null, and nulls sort last.
"""

nbCodeInBlock:
  let left = newArrowTable(
    newSchema([newField[int32]("id"), newField[string]("name")]),
    newArray(@[1'i32, 2, 3]), newArray(@["ada", "bob", "cy"]))
  let right = newArrowTable(
    newSchema([newField[int32]("id"), newField[string]("team")]),
    newArray(@[2'i32, 3, 4]), newArray(@["red", "blue", "green"]))
  let joined = joinTables(left, right, jtFullOuter, ["id"], ["id"])
  let ordered = joined.sortBy([("name", Ascending)])
  for i in 0 ..< ordered.nRows:
    echo ordered[1, string].tryGet(i), " ", ordered[3, string].tryGet(i)

nbText: """
## Join on several keys

Pass matching key lists for left and right; they pair by position. A row
matches only when every key pair is equal.
"""

nbCodeInBlock:
  let sales = newArrowTable(
    newSchema([newField[string]("region"), newField[int32]("year"),
               newField[string]("product")]),
    newArray(@["US", "UK", "US", "UK"]),
    newArray(@[2020'i32, 2020, 2021, 2021]),
    newArray(@["A", "B", "C", "D"]))
  let revenue = newArrowTable(
    newSchema([newField[string]("region"), newField[int32]("year"),
               newField[int32]("revenue")]),
    newArray(@["US", "UK", "US"]),
    newArray(@[2020'i32, 2021, 2020]),
    newArray(@[100'i32, 200, 300]))
  let joined = joinTables(
    sales, revenue, jtInner, ["region", "year"], ["region", "year"])
  let ordered = joined.sortBy([("product", Ascending), ("revenue", Ascending)])
  for i in 0 ..< ordered.nRows:
    echo ordered[2, string][i], " ", ordered[5, int32][i]

nbText: """
## Keep left rows that match

`jtLeftSemi` returns only the left table's columns, for left rows that have a
match on the right. The right table filters the left rows without adding
columns to the result.
"""

nbCodeInBlock:
  let left = newArrowTable(
    newSchema([newField[int32]("id"), newField[string]("name")]),
    newArray(@[1'i32, 2, 3]), newArray(@["ada", "bob", "cy"]))
  let right = newArrowTable(
    newSchema([newField[int32]("id"), newField[string]("team")]),
    newArray(@[2'i32, 3, 4]), newArray(@["red", "blue", "green"]))
  let joined = joinTables(left, right, jtLeftSemi, ["id"], ["id"])
  echo joined.nColumns, " columns"
  let ordered = joined.sortBy([("name", Ascending)])
  for i in 0 ..< ordered.nRows:
    echo ordered[0, int32][i], " ", ordered[1, string][i]

nbText: """
## Find left rows with no match

`jtLeftAnti` returns the opposite set: only left columns, for left rows that
have no match on the right. `jtRightSemi` and `jtRightAnti` do the same from
the right side's point of view.
"""

nbCodeInBlock:
  let left = newArrowTable(
    newSchema([newField[int32]("id"), newField[string]("name")]),
    newArray(@[1'i32, 2, 3]), newArray(@["ada", "bob", "cy"]))
  let right = newArrowTable(
    newSchema([newField[int32]("id"), newField[string]("team")]),
    newArray(@[2'i32, 3, 4]), newArray(@["red", "blue", "green"]))
  let joined = joinTables(left, right, jtLeftAnti, ["id"], ["id"])
  let ordered = joined.sortBy([("name", Ascending)])
  for i in 0 ..< ordered.nRows:
    echo ordered[0, int32][i], " ", ordered[1, string][i]

nbText: """
## Read columns when a key name repeats

Both tables' columns are kept, so a shared key name appears twice. Looking up
that name fails because it is ambiguous; read the two key columns by position
instead. Here columns 0 and 2 are both `id`.
"""

nbCodeInBlock:
  let left = newArrowTable(
    newSchema([newField[int32]("id"), newField[string]("name")]),
    newArray(@[1'i32, 2, 3]), newArray(@["ada", "bob", "cy"]))
  let right = newArrowTable(
    newSchema([newField[int32]("id"), newField[string]("team")]),
    newArray(@[2'i32, 3, 4]), newArray(@["red", "blue", "green"]))
  let joined = joinTables(left, right, jtInner, ["id"], ["id"])
  echo joined.nColumns
  for f in joined.schema.ffields:
    echo f.name
  try:
    discard joined["id", int32]
  except KeyError:
    echo "id cannot be looked up by name"
  let ordered = joined.sortBy([("name", Ascending)])
  echo ordered[0, int32][0], " ", ordered[2, int32][0]

nbSave
