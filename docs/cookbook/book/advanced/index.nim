import nimib, nimibook
import ../cookbook_theme

nbInit(theme = useCookbook)

nbText: """
# Advanced Recipes

For when the simple calls are not enough: large files, custom query plans, tight
loops, and other languages in the same process.

* [Parquet Metadata and Tuning](parquet_tuning.html): inspect files, skip row
  groups, tune the writer.
* [Query Plans with Acero](query_plans.html): build a pipeline of steps by
  hand.
* [Fast Element Access](fast_access.html): read values without copying, and
  know the rules.
* [Sharing Data over the C Interface](c_data_interface.html): hand arrays to
  other Arrow libraries.
"""
nbSave
