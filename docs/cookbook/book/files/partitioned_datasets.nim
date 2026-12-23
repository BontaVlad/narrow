import nimib, nimibook
import ../cookbook_theme
import narrow
import std/[os, tempfiles]
from std/algorithm import sorted

nbInit(theme = useCookbook)

nbText: """
# Partitioned Datasets

A dataset treats a folder of files as one table. `newDataset(path)` finds
the Parquet files under a path and reads them together; row order is not
fixed, so sort before printing. Partitioning splits rows into subfolders by
column value, and a scanner can filter rows while it reads.
"""

nbCode:
  let dir = createTempDir("narrow", "cookbook")

nbText: """
## Read a folder of files as one table

`newDataset` discovers Parquet files recursively under the folder and
exposes them as one table. Sort rows because file scan order can vary.
"""

nbCodeInBlock:
  let schema = newSchema([newField[int32]("id"),
    newField[string]("city")])
  let base = dir / "trips"
  createDir(base)
  writeTable(newArrowTable(schema, newArray(@[1'i32, 2]),
    newArray(@["Oslo", "Lima"])), base / "part-0.parquet")
  writeTable(newArrowTable(schema, newArray(@[3'i32, 4]),
    newArray(@["Rome", "Kyiv"])), base / "part-1.parquet")

  let trips = newDataset(base).toTable().sortBy([("id", Ascending)])
  echo trips.nRows, " rows"
  echo trips["city", string].combine.toSeq

nbText: """
## Scan a dataset with a filter

`newScannerBuilder` builds a scan. `setFilter` attaches an expression;
Arrow pushes it down to skip files or row groups where statistics allow,
then filters the rows it reads. Sort the result because scan order is not
fixed.
"""

nbCodeInBlock:
  let base = dir / "filtered"
  createDir(base)
  for i in 0 ..< 4:
    let t = newArrowTable(@[(id: i.int32 + 1, city: "c" & $i)])
    writeTable(t, base / ("part-" & $i & ".parquet"))

  let scan = newDataset(base).newScannerBuilder()
    .setFilter(col("id") > 2'i32)
    .finish()
  let kept = scan.toTable().sortBy([("id", Ascending)])
  echo kept["id", int32].combine.toSeq

nbText: """
## Stream scan results batch by batch

`scan()` yields record batches one at a time instead of loading every row.
Process each batch and let it go; total the rows to see the scan cover
every file.
"""

nbCodeInBlock:
  let base = dir / "stream"
  createDir(base)
  for i in 0 ..< 2:
    let t = newArrowTable(@[(id: i.int32, city: "c" & $i)])
    writeTable(t, base / ("part-" & $i & ".parquet"))

  let scanner = newDataset(base).newScannerBuilder().finish()
  var rows = 0
  var batches = 0
  for batch in scanner.scan():
    rows += batch.nRows
    inc batches
  echo batches, " batches, ", rows, " rows"

nbText: """
## Write a dataset partitioned by column

`writeDataset` with `newDirectoryPartitioning` writes one subfolder per
value of the partition column, with files named `part-{i}.parquet`. The
partition column is not stored inside the files, so reading the folder back
returns the other columns only.
"""

nbCodeInBlock:
  let table = newArrowTable(@[
    (year: 2020'i32, city: "Oslo"),
    (year: 2021'i32, city: "Lima"),
    (year: 2020'i32, city: "Rome"),
  ])
  let base = dir / "by_year"
  createDir(base)
  let part = newDirectoryPartitioning(
    newSchema([newField[int32]("year")]))
  writeDataset(table, base, newFileFormat(Parquet), partitioning = part)

  var paths: seq[string]
  for p in walkDirRec(base, relative = true):
    paths.add p
  echo paths.sorted

  let back = newDataset(base).toTable()
  echo back.nRows, " rows"
  echo "data columns: ", back.nColumns

nbText: """
## Write Hive partitions

Hive-style partitions name folders `column=value`. Write each partition into
its folder with `writeTable`. `newDataset` reads all folders together, or a
single folder for one partition; the folder value is not a column in the
returned table. (`newHivePartitioning` crashes in Arrow GLib 24.0.0, so this
recipe writes the folders directly.)
"""

nbCodeInBlock:
  let base = dir / "hive"
  let eu = newArrowTable(@[
    (city: "Oslo", n: 3'i32),
    (city: "Rome", n: 1'i32),
  ])
  let us = newArrowTable(@[(city: "Lima", n: 2'i32)])
  createDir(base / "region=eu")
  createDir(base / "region=us")
  writeTable(eu, base / "region=eu" / "part-0.parquet")
  writeTable(us, base / "region=us" / "part-0.parquet")

  var paths: seq[string]
  for p in walkDirRec(base, relative = true):
    paths.add p
  echo paths.sorted

  let all = newDataset(base).toTable()
  echo "all: ", all.nRows, " rows, ", all.nColumns, " cols"
  let one = newDataset(base / "region=us").toTable()
  echo "us: ", one["city", string].combine.toSeq

removeDir(dir)

nbSave
