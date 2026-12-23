import nimib, nimibook
import ../cookbook_theme
import narrow
import std/[options, os, tempfiles]

nbInit(theme = useCookbook)

nbText: """
# Filtering Rows

A filter keeps only the rows where a condition is true. Build the condition
from column names with `col("name")` and pass it to `filterTable`. This page
covers whole-table filtering; for every expression operator, see
[Expressions](expression_dsl.html).
"""

nbCode:
  let dir = createTempDir("narrow", "cookbook")

nbText: """
## Keep rows that match a condition

`table.filterTable(condition)` returns a new table with the matching rows;
the original table is left unchanged. Comparisons put `col("name")` on the
left and a Nim value on the right.
"""

nbCodeInBlock:
  let trips = newArrowTable(@[
    (city: "Oslo", km: 12.5),
    (city: "Lima", km: 7.0),
    (city: "Oslo", km: 3.5),
    (city: "Lima", km: 0.4),
  ])
  let long = trips.filterTable(col("km") > 5.0)
  for i in 0 ..< long.nRows:
    echo long["city", string][i], " ", long["km", float64][i]

nbText: """
## Combine conditions

`and`, `or` and `not` join comparison expressions. Put each comparison in
parentheses so the grouping is clear.
"""

nbCodeInBlock:
  let trips = newArrowTable(@[
    (city: "Oslo", km: 12.5),
    (city: "Lima", km: 7.0),
    (city: "Oslo", km: 3.5),
    (city: "Lima", km: 0.4),
  ])
  let keep = (col("city") == "Oslo" and col("km") > 5.0) or
    (col("city") == "Lima" and col("km") < 1.0)
  let result = trips.filterTable(keep)
  for i in 0 ..< result.nRows:
    echo result["city", string][i], " ", result["km", float64][i]
  let elsewhere = trips.filterTable(not (col("city") == "Oslo"))
  echo elsewhere["city", string].combine.toSeq

nbText: """
## Find rows with missing values

A comparison with a null value is null, not true, so `filterTable` drops
that row. Use `isNull` and `isValid` to select missing or present values
directly. Build a column with nulls by passing a mask where `true` marks a
null position.
"""

nbCodeInBlock:
  let schema = newSchema([
    newField[int32]("id"),
    newField[float64]("score"),
  ])
  let scores = newArray(@[9.5, 4.0, 7.5, 3.0],
    mask = @[false, false, true, false])
  let trips = newArrowTable(schema, newArray(@[1'i32, 2, 3, 4]), scores)
  let high = trips.filterTable(col("score") > 5.0)
  let missing = trips.filterTable(isNull(col("score")))
  let scored = trips.filterTable(isValid(col("score")))
  echo "over 5: ", high["id", int32].combine.toSeq
  echo "missing: ", missing["id", int32].combine.toSeq
  echo "scored: ", scored["id", int32].combine.toSeq

nbText: """
## Filter with a boolean mask

A `BooleanArray` is a mask where `true` keeps the row and `false` drops it.
`newBooleanArray` builds one from a `seq[bool]`; pass it to `filter` on a
table or on an array. The mask needs one entry per row.
"""

nbCodeInBlock:
  let trips = newArrowTable(@[
    (city: "Oslo", km: 12.5),
    (city: "Lima", km: 7.0),
    (city: "Oslo", km: 3.5),
  ])
  let mask = newBooleanArray(@[true, false, true])
  let kept = trips.filter(mask)
  echo kept["city", string].combine.toSeq
  echo trips["km", float64].combine.filter(mask).toSeq

nbText: """
## Filter rows, then group the result

`filterTable` returns a new `ArrowTable`, so you can pass it straight to
`groupBy`. Only the matching rows take part in the groups. See
[Statistics and Grouping](grouping.html) for more aggregations.
"""

nbCodeInBlock:
  let trips = newArrowTable(@[
    (city: "Oslo", km: 12.5),
    (city: "Lima", km: 7.0),
    (city: "Oslo", km: 3.5),
    (city: "Lima", km: 0.4),
  ])
  let perCity = trips
    .filterTable(col("km") > 1.0)
    .groupBy("city")
    .aggregate([(field: "km", fn: "sum", output: "total")])
    .sortBy([("city", Ascending)])
  for i in 0 ..< perCity.nRows:
    echo perCity["city", string][i], ": ", perCity["total", float64][i]

nbText: """
## Filter while reading a Parquet file

`readTable(path, filter)` uses the file's statistics to skip row groups that
cannot match, then filters the rows it did read. Pass a list of columns as the third argument to
read only those columns, in that order. The recipe writes the file first so
it runs on its own.
"""

nbCodeInBlock:
  let trips = newArrowTable(@[
    (city: "Oslo", km: 12.5),
    (city: "Lima", km: 7.0),
    (city: "Oslo", km: 3.5),
    (city: "Lima", km: 0.4),
  ])
  writeTable(trips, dir / "trips.parquet")
  let long = readTable(dir / "trips.parquet", col("km") > 5.0, @["city"])
  for city in long["city", string]:
    echo city

nbText: """
## Decide what a null in a mask means

A mask entry can be null. By default (`Drop`) that row is dropped, just like
`false`. Set `nullSelectionBehavior` to `EmitNull` on a `FilterOptions` and
pass it to `filter` to keep the row with every value set to null.
"""

nbCodeInBlock:
  let trips = newArrowTable(@[
    (city: "Oslo", km: 12.5),
    (city: "Lima", km: 7.0),
    (city: "Oslo", km: 3.5),
  ])
  let mask = newBooleanArray(@[some(true), none(bool), some(false)])
  let dropped = trips.filter(mask)
  echo "dropped: ", dropped.nRows, " row"
  var options = newFilterOptions()
  options.nullSelectionBehavior = EmitNull
  let kept = trips.filter(mask, options)
  echo "kept: ", kept.nRows, " rows"
  for i in 0 ..< kept.nRows:
    if kept.isNull(i, "city"):
      echo i, ": null"
    else:
      echo i, ": ", kept["city", string][i]

nbCode:
  removeDir(dir)

nbSave
