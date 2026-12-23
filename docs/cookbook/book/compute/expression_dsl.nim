import nimib, nimibook
import ../cookbook_theme
import narrow
import std/[os, tempfiles]

nbInit(theme = useCookbook)

nbText: """
# Expressions

An expression describes a condition or a computed value, built from column
names with `col("name")`. Pass expressions to `filterTable` to select rows
(see [Filtering Rows](filtering.html)) or to `projectTable` to add computed
columns. This page is a reference by task: the table lists the operators,
then each recipe shows one in use.
"""

nbText: """
## Operators at a glance

| Task | Write |
| --- | --- |
| Compare with a value | `col("km") > 10.0` |
| Compare two expressions | `gt(col("a"), col("b"))` |
| Combine conditions | `a and b`, `a or b`, `not a` |
| Null check | `isNull(col("score"))`, `isValid(col("score"))` |
| Arithmetic | `col("km") * newLiteralExpression(2.0)` |
| String test | `col("name").startsWith("Al")` |
| Regex test | `col("name").matchSubstringRegex("^Al")` |
| Case and length | `col("name").toLower`, `col("name").len` |
| Conditional | `newCallExpression("if_else", [cond, a, b])` |
| Print the tree | `echo expr` |

Comparison operators take a scalar value on the right, not another
expression; use `eq`, `lt`, `gt`, `le` or `ge` when both sides are
expressions. Arithmetic operators take two expressions, so wrap a constant in
`newLiteralExpression`.
"""

nbText: """
## Compare a column with a value

`col("age") >= 18'i32` builds a comparison expression. Keep the Nim type of
the literal (`'i32`, `'i64`, `'f64`, string, `bool`) matching the column
type. Filtering keeps the rows where the comparison is true.
"""

nbCodeInBlock:
  let people = newArrowTable(@[
    (name: "Ada", age: 36'i32),
    (name: "Linus", age: 17'i32),
    (name: "Grace", age: 45'i32),
  ])
  let adults = col("age") >= 18'i32
  echo adults
  let result = people.filterTable(adults)
  echo result["name", string].combine.toSeq

nbText: """
## Compute a value from a column

Arithmetic operators take two expressions, so wrap constants with
`newLiteralExpression`. `projectTable(table, expressions, names)` evaluates
the expressions for every row and returns a new table with only those
columns.
"""

nbCodeInBlock:
  let trips = newArrowTable(@[
    (city: "Oslo", km: 12.5),
    (city: "Lima", km: 7.0),
  ])
  let roundTrip = projectTable(trips, [
    col("city"),
    col("km") * newLiteralExpression(2.0),
  ], @["city", "round_trip"])
  for i in 0 ..< roundTrip.nRows:
    echo roundTrip["city", string][i], ": ",
      roundTrip["round_trip", float64][i]

nbText: """
## Search text in a column

String helpers are methods on an expression: `startsWith`, `endsWith`,
`contains` and `matchSubstringRegex`. `contains`, `startsWith` and `endsWith`
take an optional `ignoreCase` flag; regex uses `matchSubstringRegex`.
"""

nbCodeInBlock:
  let names = newArrowTable(@[
    (name: "Alice"),
    (name: "Bob"),
    (name: "Alina"),
    (name: "Liam"),
  ])
  let al = names.filterTable(col("name").startsWith("Al"))
  echo al["name", string].combine.toSeq
  let anyCase = names.filterTable(
    col("name").contains("LI", ignoreCase = true))
  echo anyCase["name", string].combine.toSeq
  let pattern = names.filterTable(
    col("name").matchSubstringRegex("^Al.*a$"))
  echo pattern["name", string].combine.toSeq

nbText: """
## Change case and measure length

`toLower` and `toUpper` return a new string expression, and `len` returns its
length as an `int32`. Use them in `projectTable` to build new columns, or in
`filterTable` to compare against a value.
"""

nbCodeInBlock:
  let names = newArrowTable(@[
    (name: "Alice"),
    (name: "Bob"),
  ])
  let shaped = projectTable(names, [
    col("name").toLower,
    col("name").toUpper,
    col("name").len,
  ], @["lower", "upper", "letters"])
  echo shaped["lower", string].combine.toSeq
  echo shaped["upper", string].combine.toSeq
  echo shaped["letters", int32].combine.toSeq

nbText: """
## Check for null values

`isNull(col("name"))` is true for a null row and `isValid` is its opposite.
Both return a boolean expression, so you can pass them to `filterTable` or
`projectTable`.
"""

nbCodeInBlock:
  let schema = newSchema([
    newField[int32]("id"),
    newField[float64]("score"),
  ])
  let scores = newArray(@[9.5, 4.0, 7.5, 3.0],
    mask = @[false, false, true, false])
  let trips = newArrowTable(schema, newArray(@[1'i32, 2, 3, 4]), scores)
  echo isNull(col("score"))
  echo isValid(col("score"))
  let scored = trips.filterTable(isValid(col("score")))
  echo scored["id", int32].combine.toSeq

nbText: """
## Return one of two values

Use the `if_else` function through `newCallExpression`: the first argument is
the condition, then the value when true and the value when false. All three
arguments are expressions, so wrap plain values in `newLiteralExpression`.
"""

nbCodeInBlock:
  let results = newArrowTable(@[
    (student: "Ada", score: 9.5),
    (student: "Linus", score: 4.0),
    (student: "Grace", score: 7.5),
  ])
  let graded = projectTable(results, [
    col("student"),
    newCallExpression("if_else", [
      col("score") >= 7.0,
      newLiteralExpression("pass"),
      newLiteralExpression("fail"),
    ]),
  ], @["student", "grade"])
  for i in 0 ..< graded.nRows:
    echo graded["student", string][i], ": ", graded["grade", string][i]

nbText: """
## Test membership in a list

Chain comparisons with `or` to keep rows whose value is one of a few
choices. Comparisons on a null value are null, so they do not match.
"""

nbCodeInBlock:
  let orders = newArrowTable(@[
    (id: 1'i32, city: "Oslo"),
    (id: 2'i32, city: "Lima"),
    (id: 3'i32, city: "Bergen"),
    (id: 4'i32, city: "Rome"),
  ])
  let wanted = (col("city") == "Oslo") or (col("city") == "Lima")
  let kept = orders.filterTable(wanted)
  echo kept["id", int32].combine.toSeq

nbText: """
## Compare dates

A date literal is `gtypes.Date32(days)`, where `days` is counted from
1970-01-01; it prints as an ISO date. `readCSV` turns a column of ISO dates
into a `date32` column, which you can filter with that literal.
"""

nbCodeInBlock:
  let dir = createTempDir("narrow", "cookbook")
  writeFile(dir / "trips.csv", """
id,day
1,2023-12-31
2,2024-01-01
3,2024-05-06
""")
  let trips = readCSV(dir / "trips.csv")
  echo trips.schema

  let recent = col("day") >= gtypes.Date32(19723)
  echo recent
  echo trips.filterTable(recent)["id", int64].combine.toSeq
  removeDir(dir)

nbText: """
## Print an expression

`echo` on an expression prints its tree in prefix form. Use it to check how
parentheses and operator precedence were parsed; the printed text is for
reading, not for parsing back.
"""

nbCodeInBlock:
  let expr = (col("km") > 1.0) and (col("city") == "Oslo")
  echo expr
  echo col("name").contains("li", ignoreCase = true)
  echo newCallExpression("if_else", [
    col("score") >= 7.0,
    newLiteralExpression("pass"),
    newLiteralExpression("fail"),
  ])

nbSave
