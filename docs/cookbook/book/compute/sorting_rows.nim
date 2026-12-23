import nimib, nimibook
import ../cookbook_theme
import narrow
import std/[options]

nbInit(theme = useCookbook)

nbText: """
# Sorting and Picking Rows

Arrow compute sorts an array by first producing an array of row indices, then
gathering the values in that order. Tables wrap that pair into `sortBy`, and
the same index array drives `take` when you want specific rows. Start with
sorting an array, then move on to tables, tie-breaking, nulls and selecting
rows.

## Sort an array

`sortIndices` returns `uint64` positions into the original array; `take` builds
a new array with the values in that order. Equal values keep their original
relative order.
"""

nbCodeInBlock:
  let temps = newArray(@[21'i32, 14, 19, 14, 25])
  let order = sortIndices(temps)
  let sorted = take(temps, order)
  echo order.toSeq
  echo sorted.toSeq

nbText: """
## Sort a table by one column

`sortBy` takes `(column name, SortOrder)` pairs and returns a new table. The
input table is not changed.
"""

nbCodeInBlock:
  let teams = newArrowTable(
    newSchema([newField[string]("name"), newField[int32]("score")]),
    newArray(@["ada", "bob", "cy"]),
    newArray(@[72'i32, 91, 85]))
  let ranked = teams.sortBy([("score", Ascending)])
  for i in 0 ..< ranked.nRows:
    echo ranked["name", string][i], " ", ranked["score", int32][i]

nbText: """
## Sort descending

Pass `Descending` wherever a sort order is accepted, in `sortIndices` for
an array and in `sortBy` for a table.
"""

nbCodeInBlock:
  let teams = newArrowTable(
    newSchema([newField[string]("name"), newField[int32]("score")]),
    newArray(@["ada", "bob", "cy"]),
    newArray(@[72'i32, 91, 85]))
  let ranked = teams.sortBy([("score", Descending)])
  for i in 0 ..< ranked.nRows:
    echo ranked["name", string][i], " ", ranked["score", int32][i]

nbText: """
## Sort by several columns

List the keys in priority order. Each later column only breaks ties left by the
earlier ones.
"""

nbCodeInBlock:
  let events = newArrowTable(
    newSchema([newField[string]("day"), newField[int32]("hour")]),
    newArray(@["mon", "tue", "mon", "tue"]),
    newArray(@[9'i32, 8, 8, 9]))
  let ordered = events.sortBy([("day", Ascending), ("hour", Ascending)])
  for i in 0 ..< ordered.nRows:
    echo ordered["day", string][i], " ", ordered["hour", int32][i]

nbText: """
## Where nulls go

In `newArray(values, mask = [...])`, `true` marks a null. Nulls sort last in
both ascending and descending order, and the wrapper offers no nulls-first
setting. `tryGet` shows each result as `some(value)` or `none`.
"""

nbCodeInBlock:
  let vals = newArray(@[3'i32, 1, 2], mask = [false, true, false])
  let up = take(vals, sortIndices(vals, Ascending))
  let down = take(vals, sortIndices(vals, Descending))
  for i in 0 ..< up.len:
    echo i, " asc=", up.tryGet(i), " desc=", down.tryGet(i)

nbText: """
## Take the top N rows

Sort first, then slice the first `length` rows with `slice(offset, length)`.
`slice` returns a new table.
"""

nbCodeInBlock:
  let teams = newArrowTable(
    newSchema([newField[string]("name"), newField[int32]("score")]),
    newArray(@["ada", "bob", "cy"]),
    newArray(@[72'i32, 91, 85]))
  let ranked = teams.sortBy([("score", Descending)])
  let topTwo = ranked.slice(0, 2)
  echo topTwo.nRows
  for i in 0 ..< topTwo.nRows:
    echo topTwo["name", string][i]

nbText: """
## Pick rows by index

`take` accepts row indices as `Array[uint64]` and works on tables and arrays.
The order of the indices is the order of the result.
"""

nbCodeInBlock:
  let teams = newArrowTable(
    newSchema([newField[string]("name"), newField[int32]("score")]),
    newArray(@["ada", "bob", "cy"]),
    newArray(@[72'i32, 91, 85]))
  let picked = take(teams, newArray(@[2'u64, 0]))
  for i in 0 ..< picked.nRows:
    echo picked["name", string][i], " ", picked["score", int32][i]
  echo take(newArray(@[10'i32, 20, 30]), newArray(@[2'u64, 1])).toSeq

nbSave
