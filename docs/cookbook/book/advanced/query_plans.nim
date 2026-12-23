import nimib, nimibook
import ../cookbook_theme
import narrow

nbInit(theme = useCookbook)

nbText: """
# Query Plans with Acero

Acero is Arrow's in-memory execution engine. A query plan is a graph of
nodes that pass batches of rows: a source reads a table or batch, a filter
keeps matching rows, a project computes columns, an aggregate groups and
sums, a hash join combines two inputs, and a sink collects the result. Most
work needs one helper call; this chapter uses those first, then builds a
plan node by node when you need more control.
"""

nbText: """
## Filter rows with one call

`filterTable(table, predicate)` builds a source, a filter node and a sink
and returns the matching rows as a new table. The predicate is an
`Expression` built from `col`, comparisons and `and`/`or`/`not`.
"""

nbCodeInBlock:
  let schema = newSchema([
    newField[int32]("age"), newField[string]("name")])
  let table = newArrowTable(schema,
    newArray(@[10'i32, 25, 30, 40, 70]),
    newArray(@["a", "b", "c", "d", "e"]))
  let adults = filterTable(table,
    (col("age") >= 18'i32) and (col("age") < 65'i32))
  echo adults.nRows, " rows: ", @(adults["name", string])

nbText: """
## Select and compute columns

`projectTable(table, expressions, names)` outputs one column per expression
in order. An expression can be a plain `col`, arithmetic on two columns, or
a compute function. Pass `names` to name the outputs.
"""

nbCodeInBlock:
  let schema = newSchema([
    newField[string]("item"), newField[int32]("price"),
    newField[int32]("qty")])
  let table = newArrowTable(schema,
    newArray(@["pen", "book", "bag"]),
    newArray(@[10'i32, 20, 30]),
    newArray(@[1'i32, 2, 3]))
  let computed = projectTable(table,
    [col("item"), col("price") * col("qty")], ["item", "total"])
  echo computed.nColumns, " columns: ", computed.schema[0].name, ", ",
    computed.schema[1].name
  echo @(computed["total", int32])

nbText: """
## Group and aggregate

`table.groupBy(key).aggregate(specs)` groups rows by one or more columns
and computes one output per `(field, fn, output)` tuple. `aggregateTable`
does the same without the `groupBy` step. The aggregate node names the key
columns first, then the outputs. Sort the result before printing: hash
aggregation does not promise an output order.
"""

nbCodeInBlock:
  let schema = newSchema([
    newField[string]("dept"), newField[int32]("salary")])
  let table = newArrowTable(schema,
    newArray(@["b", "a", "b", "a"]),
    newArray(@[10'i32, 20, 30, 40]))
  let result = table.groupBy("dept").aggregate([
    (field: "salary", fn: "sum", output: "total")])
  let sorted = result.sortBy([("dept", Ascending)])
  let depts = @(sorted["dept", string])
  let totals = @(sorted["total", int64])
  for i in 0 ..< depts.len:
    echo depts[i], ": ", totals[i]

nbText: """
## Join two tables

`joinTables(left, right, joinType, leftKeys, rightKeys)` runs a hash join.
Both key columns stay in the output, so the result can have two columns
with the same name. Select the columns you want with `projectTable` before
sorting by name.
"""

nbCodeInBlock:
  let leftSchema = newSchema([
    newField[int32]("id"), newField[string]("name")])
  let rightSchema = newSchema([
    newField[int32]("id"), newField[string]("score")])
  let left = newArrowTable(leftSchema,
    newArray(@[1'i32, 2, 3]), newArray(@["a", "b", "c"]))
  let right = newArrowTable(rightSchema,
    newArray(@[2'i32, 3, 5]), newArray(@["x", "y", "z"]))
  let joined = joinTables(left, right, jtInner, ["id"], ["id"])
  let slim = projectTable(joined,
    [col("name"), col("score")], ["name", "score"])
  let sorted = slim.sortBy([("name", Ascending)])
  echo joined.nColumns, " -> ", slim.nColumns, " columns"
  echo @(sorted["name", string]), " ", @(sorted["score", string])

nbText: """
## Build a plan node by node

Create a thread pool and an execution context, then an empty plan. Add a
source node from a table, a filter node, and a sink. `plan.validate()`
checks the graph; get the reader with `getReader(node.outputSchema)` on the
sink options before `plan.start()`. The reader streams batches while the
plan runs, so read all rows, then `plan.wait()` to finish and raise any
execution error.
"""

nbCodeInBlock:
  let table = newArrowTable(
    newSchema([newField[int32]("id"), newField[string]("name")]),
    newArray(@[1'i32, 2, 3, 4, 5]),
    newArray(@["a", "b", "c", "d", "e"]))
  let ctx = newExecuteContext(newThreadPool().toExecutor)
  let plan = newExecutePlan(ctx)
  let source = plan.buildSourceNode(newSourceNodeOptions(table))
  let filtered = plan.buildFilterNode(source,
    newFilterNodeOptions(col("id") > 2'i32))
  let sinkOpts = newSinkNodeOptions()
  discard plan.buildSinkNode(filtered, sinkOpts)
  plan.validate()
  let reader = sinkOpts.getReader(filtered.outputSchema)
  plan.start()
  let result = reader.readAll()
  plan.wait()
  echo result.nRows, " rows: ", @(result["name", string])

nbText: """
## Chain filter and project nodes

Any node can feed the next. Here a source feeds a filter, the filter feeds a
project, and the project feeds the sink. The project node owns the output
schema, so read its `outputSchema` for the sink reader.
"""

nbCodeInBlock:
  let table = newArrowTable(
    newSchema([
      newField[string]("item"), newField[int32]("price"),
      newField[int32]("qty")]),
    newArray(@["pen", "book", "bag", "cup"]),
    newArray(@[10'i32, 20, 30, 5]),
    newArray(@[1'i32, 2, 1, 4]))
  let ctx = newExecuteContext(newThreadPool().toExecutor)
  let plan = newExecutePlan(ctx)
  let source = plan.buildSourceNode(newSourceNodeOptions(table))
  let filtered = plan.buildFilterNode(source,
    newFilterNodeOptions(col("price") >= 10'i32))
  let projected = plan.buildProjectNode(filtered,
    newProjectNodeOptions([col("item"), col("price") * col("qty")],
      ["item", "total"]))
  let sinkOpts = newSinkNodeOptions()
  discard plan.buildSinkNode(projected, sinkOpts)
  plan.validate()
  let reader = sinkOpts.getReader(projected.outputSchema)
  plan.start()
  let result = reader.readAll()
  plan.wait()
  echo @(result["item", string]), " ",
    @(result["total", int32])

nbText: """
## Aggregate inside a plan

An aggregate node takes `Aggregation` descriptors and optional group keys.
With keys, pass the `hash_` prefix (`hash_sum`, `hash_count`) as
`aggregateTable` does for you; without keys use `sum`, `count`, and so on.
The output schema has the keys first, then each output name.
"""

nbCodeInBlock:
  let table = newArrowTable(
    newSchema([newField[string]("dept"), newField[int32]("salary")]),
    newArray(@["a", "b", "a", "b"]),
    newArray(@[20'i32, 10, 40, 30]))
  let ctx = newExecuteContext(newThreadPool().toExecutor)
  let plan = newExecutePlan(ctx)
  let source = plan.buildSourceNode(newSourceNodeOptions(table))
  let aggOpts = newAggregateNodeOptions(
    [newAggregation("hash_sum", "salary", "total")], ["dept"])
  let aggNode = plan.buildAggregateNode(source, aggOpts)
  let sinkOpts = newSinkNodeOptions()
  discard plan.buildSinkNode(aggNode, sinkOpts)
  plan.validate()
  let reader = sinkOpts.getReader(aggNode.outputSchema)
  plan.start()
  let result = reader.readAll()
  plan.wait()
  let sorted = result.sortBy([("dept", Ascending)])
  echo "groups: ", @(sorted["dept", string])
  echo "totals: ", @(sorted["total", int64])

nbText: """
## When the helpers are enough

`filterTable`, `projectTable`, `groupBy`/`aggregateTable` and `joinTables`
each build a small plan and run it, with their own thread pool. Reach for a
hand-built plan when you need several filters and projections in one pass,
a join that limits its output columns with `setLeftOutputs` or
`setRightOutputs` on `HashJoinNodeOptions`, or explicit `start`/`stop`/`wait`
control. For row filtering without a plan, see
[Filtering Rows](../compute/filtering.html); for joins, see
[Joins](../compute/joins.html).
"""

nbSave
