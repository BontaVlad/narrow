import nimib, nimibook
import ./cookbook_theme
import narrow
import std/[os, tempfiles]

nbInit(theme = useCookbook)

nbText: """
# narrow Cookbook

Short, working recipes for using [Apache Arrow](https://arrow.apache.org) from
Nim with [narrow](https://github.com/BontaVlad/narrow).

Every recipe in this book runs when the book is built. The output under each
snippet is the real output of that code. If a recipe breaks, the build fails.

For the full list of procs and types, see the
[API reference](https://bontavlad.github.io/narrow/).

## A five-minute tour

Arrow keeps data in columns. An *array* is one column, and a *table* is a set
of named columns. The quickest way to a table is a `seq` of named tuples.
"""

nbCodeInBlock:
  let trips = newArrowTable(@[
    (city: "Oslo", km: 12.5),
    (city: "Lima", km: 7.0),
    (city: "Oslo", km: 3.5),
  ])

  echo trips.nRows, " rows, ", trips.nColumns, " columns"
  echo trips.schema

  # Read a column by name, as a Nim type.
  for km in trips["km", float64]:
    echo km

nbText: """
Next: filter, group, and sort. Each step returns a new table and leaves the
old one alone.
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
    .sortBy([("total", Descending)])

  let cities = perCity["city", string]
  let totals = perCity["total", float64]
  for i in 0 ..< perCity.nRows:
    echo cities[i], ": ", totals[i], " km"

nbText: """
Last: save the table to a Parquet file and read back only one of its columns.
"""

nbCodeInBlock:
  let dir = createTempDir("narrow", "cookbook")
  let trips = newArrowTable(@[
    (city: "Oslo", km: 12.5),
    (city: "Lima", km: 7.0),
  ])

  writeTable(trips, dir / "trips.parquet")
  let cities = readTable(dir / "trips.parquet", @["city"])
  echo cities["city", string].combine.toSeq

  removeDir(dir)

nbText: """
## Which API should I use?

Start with the calls that take and return whole tables. Move down to builders,
readers, and plans only when you need the control.

| I want to… | Use |
| --- | --- |
| Turn a `seq` into a column | [`newArray(values)`](basics/arrow_arrays.html) |
| Build a table | [`newArrowTable(rows)` or `newArrowTable(schema, arrays…)`](basics/arrow_tables.html) |
| Read a column | [`table["name", T]`](basics/arrow_tables.html) |
| Read and write Parquet | [`readTable`, `writeTable`](files/parquet_files.html) |
| Read and write CSV | [`readCSV`, `writeCsv`](files/csv_files.html) |
| Read JSON lines | [`readJSON`](files/json_files.html) |
| Exchange data fast between programs | [`writeIpcFile`, `readIpcFile`](files/ipc_files.html) |
| Treat a folder of files as one table | [`newDataset(path).toTable`](files/partitioned_datasets.html) |
| Keep only some rows | [`table.filterTable(col("x") > 1)`](compute/filtering.html) |
| Total or average per group | [`table.groupBy("key").aggregate(…)`](compute/grouping.html) |
| Sort rows | [`table.sortBy([("x", Descending)])`](compute/sorting_rows.html) |
| Convert a column's type | [`castTo`, `castTable`](compute/changing_types.html) |
| Combine two tables | [`joinTables`](compute/joins.html) |
| Call any other Arrow function | [`call("name", args…)`](compute/compute_functions.html) |
| Loop over values with no copies | [`toOpenArray`](advanced/fast_access.html) |

## How to read this book

* **Basics** covers installing narrow and working with arrays, tables, and
  schemas. Read it in order if you are new.
* **Data Types** shows how Arrow values map to Nim.
* **Reading and Writing Files** covers Parquet, CSV, JSON, Arrow's own
  formats, and folders of files.
* **Working with Data** covers grouping, filtering, sorting, converting, and
  joining.
* **Advanced Recipes** covers file tuning, query plans, zero-copy access, and
  sharing data with other libraries.

Every recipe makes its own small data, so each one runs on its own. All of them
start with this import:

```nim
import narrow
```
"""
nbSave
