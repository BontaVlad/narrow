import nimib, nimibook
import ../cookbook_theme
import narrow
from std/algorithm import sort

nbInit(theme = useCookbook)

nbText: """
# Statistics and Grouping

This page sums up columns and groups rows by their values. Every recipe
builds its own small table and prints the result. Groups can come back in any
order, so sort the result before printing it.
"""

nbText: """
## Add up, average and count a column

`sum`, `mean` and `count` take a single `Array`, not a table column. A table
column is a `ChunkedArray`, so call `combine` first to join its chunks into
one array. `mean` skips nulls; `count` counts every position unless you pass
`newCountOptions(OnlyValid)`.
"""

nbCodeInBlock:
  let trips = newArrowTable(@[
    (city: "Oslo", km: 12.5),
    (city: "Lima", km: 7.0),
    (city: "Oslo", km: 3.5),
  ])
  let km = trips["km", float64].combine
  echo sum(km), " km over ", count(km), " trips"
  echo "mean: ", mean(km)

nbText: """
## Find the smallest and largest value

`aggregateTable(table, [], aggregations)` runs aggregations over the whole
table without grouping and returns a one-row table. Use it for `min` and
`max`; read the result by column name and type.
"""

nbCodeInBlock:
  let sales = newArrowTable(@[
    (month: "Jan", amount: 120.0),
    (month: "Feb", amount: 95.0),
    (month: "Mar", amount: 150.0),
  ])
  let bounds = aggregateTable(sales, [], [
    (field: "amount", fn: "min", output: "low"),
    (field: "amount", fn: "max", output: "high"),
  ])
  echo "$", bounds["low", float64][0], " to $",
    bounds["high", float64][0]

nbText: """
## Count how often each value appears

`countValues(array)` returns a `StructArray` with two fields: `values` and
`counts`. Its `len` is the number of distinct values. Sort the pairs
yourself so the output is stable.
"""

nbCodeInBlock:
  let cities = newArray(@["Oslo", "Lima", "Oslo", "Bergen", "Oslo", "Lima"])
  let cv = countValues(cities)
  let values = cv.getField[:string](0)
  let counts = cv.getField[:int64](1)
  var rows: seq[(int64, string)]
  for i in 0 ..< cv.len:
    rows.add((counts[i], values[i]))
  rows.sort()
  echo cv.len, " distinct cities"
  for row in rows:
    echo row[1], ": ", row[0]

nbText: """
## Group by one column

`table.groupBy("city")` makes a grouping descriptor; `.aggregate` takes a
list of `(field, fn, output)` tuples. Each aggregation adds one output column
named by `output`. Sort the grouped table to get a fixed order.
"""

nbCodeInBlock:
  let trips = newArrowTable(@[
    (city: "Oslo", km: 12.5),
    (city: "Lima", km: 7.0),
    (city: "Oslo", km: 3.5),
  ])
  let perCity = trips.groupBy("city").aggregate([
    (field: "km", fn: "sum", output: "total"),
    (field: "km", fn: "count", output: "trips"),
  ]).sortBy([("city", Ascending)])
  for i in 0 ..< perCity.nRows:
    echo perCity["city", string][i], ": ",
      perCity["trips", int64][i], " trips, ",
      perCity["total", float64][i], " km"

nbText: """
## Compute several statistics per group

Pass as many aggregations as you need in the same `.aggregate` call. Each
one reads one input column and writes one result column, so sums, averages
and counts can come from the same field.
"""

nbCodeInBlock:
  let sales = newArrowTable(@[
    (region: "North", amount: 120.0),
    (region: "South", amount: 90.0),
    (region: "North", amount: 80.0),
    (region: "South", amount: 110.0),
    (region: "North", amount: 100.0),
    (region: "South", amount: 70.0),
  ])
  let summary = sales.groupBy("region").aggregate([
    (field: "amount", fn: "sum", output: "total"),
    (field: "amount", fn: "mean", output: "avg"),
    (field: "amount", fn: "min", output: "low"),
    (field: "amount", fn: "max", output: "high"),
    (field: "amount", fn: "count", output: "n"),
  ]).sortBy([("region", Ascending)])
  for i in 0 ..< summary.nRows:
    echo summary["region", string][i], ": total ",
      summary["total", float64][i], ", avg ",
      summary["avg", float64][i], ", range ",
      summary["low", float64][i], "..", summary["high", float64][i],
      " (", summary["n", int64][i], ")"

nbText: """
## Group by several columns

`groupBy(["city", "season"])` groups by the combination of keys. The key
columns come first in the result, in the order you listed them.
"""

nbCodeInBlock:
  let trips = newArrowTable(@[
    (city: "Oslo", season: "winter", km: 12.5),
    (city: "Oslo", season: "summer", km: 20.0),
    (city: "Lima", season: "winter", km: 7.0),
    (city: "Oslo", season: "winter", km: 3.5),
  ])
  let bySeason = trips.groupBy(["city", "season"]).aggregate([
    (field: "km", fn: "sum", output: "total"),
    (field: "km", fn: "max", output: "longest"),
  ]).sortBy([("city", Ascending), ("season", Ascending)])
  for i in 0 ..< bySeason.nRows:
    echo bySeason["city", string][i], " ",
      bySeason["season", string][i], ": ",
      bySeason["total", float64][i], " km, longest ",
      bySeason["longest", float64][i]

nbText: """
## Count distinct values per group

Use the `count_distinct` aggregation to count different values of a field in
each group. With `count` on the same field you get the number of rows in that
group.
"""

nbCodeInBlock:
  let visits = newArrowTable(@[
    (city: "Oslo", month: "May"),
    (city: "Oslo", month: "Jun"),
    (city: "Oslo", month: "May"),
    (city: "Lima", month: "Apr"),
    (city: "Lima", month: "Apr"),
  ])
  let perCity = visits.groupBy("city").aggregate([
    (field: "month", fn: "count_distinct", output: "months"),
    (field: "month", fn: "count", output: "visits"),
  ]).sortBy([("city", Ascending)])
  for i in 0 ..< perCity.nRows:
    echo perCity["city", string][i], ": ",
      perCity["months", int64][i], " months, ",
      perCity["visits", int64][i], " visits"

nbSave
