import nimib, nimibook
import ../cookbook_theme

nbInit(theme = useCookbook)

nbText: """
# Working with Data

Summarise, select, convert, and combine data. The work is done by Arrow's own
compute engine; you describe what you want.

* [Statistics and Grouping](grouping.html): totals, averages, counts, and group
  by.
* [Filtering Rows](filtering.html): keep the rows that match a condition.
* [Expressions](expression_dsl.html): the full language for conditions and
  computed values.
* [Sorting and Picking Rows](sorting_rows.html): order rows, take the top few,
  pick by position.
* [Changing Types](changing_types.html): convert columns safely.
* [Arithmetic and Compute Functions](compute_functions.html): array math, and
  any Arrow function by name.
* [Joins](joins.html): combine two tables on shared keys.
"""
nbSave
