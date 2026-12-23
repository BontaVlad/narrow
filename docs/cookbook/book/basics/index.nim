import nimib, nimibook
import ../cookbook_theme

nbInit(theme = useCookbook)

nbText: """
# Basics

Start here. These chapters cover the everyday path: install narrow, put data
into arrays and tables, read it back, and make sense of errors.

* [Installation](installation.html): install Arrow GLib and narrow, and run a
  first program.
* [Arrays](arrow_arrays.html): one column of values: create, read, slice,
  handle missing values.
* [Tables](arrow_tables.html): named columns: build, print, add, replace, and
  join end to end.
* [Record Batches](record_batches.html): the smaller unit used for streaming
  data.
* [Schemas and Fields](schemas.html): column names, types, and metadata.
* [Errors and Troubleshooting](troubleshooting.html): read error messages and
  fix common problems.
"""
nbSave
