import nimib, nimibook
import ../cookbook_theme

nbInit(theme = useCookbook)

nbText: """
# Reading and Writing Files

Move tables between memory and disk. If you are free to choose a format, use
Parquet for storage and Arrow IPC for fast exchange between programs.

* [Parquet](parquet_files.html): compact column files; read only the columns
  and rows you need.
* [CSV](csv_files.html): read and write delimited text, control types and
  headers.
* [JSON](json_files.html): read files with one JSON object per line.
* [Arrow IPC and Feather](ipc_files.html): fast files and streams in Arrow's
  own format.
* [Partitioned Datasets](partitioned_datasets.html): treat a folder of files as
  one table.
* [Filesystems and Compression](filesystems.html): list, copy, and compress
  files, and reach S3.
"""
nbSave
