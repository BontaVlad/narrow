import nimib, nimibook
import ../cookbook_theme
import narrow
import std/[algorithm, sequtils, strutils]

nbInit(theme = useCookbook)

nbText: """
# Arithmetic and Compute Functions

Arrow exposes its compute kernels by name: arithmetic, comparison, reductions
and many others. Narrow wraps common ones as procs (`multiply`, `greater`,
`sum`) and leaves every kernel reachable through `call` or `find`. Results come
back as a `Datum`, which you cast back to an array or scalar.

## Do arithmetic on arrays

`multiply`, `subtract` and `divide` take two arrays or an array and a scalar,
and return a `Datum`. Use `toTyped[T](datum.toArray())` to read it back. Give
the scalar the same type suffix as the array (`3'i32`, `4.0'f64`) so Arrow
keeps the element type.
"""

nbCodeInBlock:
  let counts = newArray(@[2'i32, 4, 6])
  echo toTyped[int32](multiply(counts, 3'i32).toArray()).toSeq
  echo toTyped[int32](subtract(counts, 1'i32).toArray()).toSeq
  let prices = newArray(@[10.0'f64, 20.0])
  echo toTyped[float64](divide(prices, 4.0'f64).toArray()).toSeq

nbText: """
## Compare arrays element by element

`equal`, `greater`, `less`, `greaterEqual` and `lessEqual` produce a boolean
array in a `Datum`. Cast it with `toTyped[bool]`. The result is a mask you can
hand to `filter`; see [Filtering Rows](filtering.html).
"""

nbCodeInBlock:
  let scores = newArray(@[1'i32, 5, 3, 8])
  echo toTyped[bool](greater(scores, 3'i32).toArray()).toSeq
  echo toTyped[bool](equal(scores, 3'i32).toArray()).toSeq

nbText: """
## Sum, average and count

`sum` returns `int64` for signed integers, `uint64` for unsigned integers and
`float64` for floats; `mean` always returns `float64`. `count` counts every element by default, including
nulls; pass `CountMode` `OnlyValid` or `OnlyNull` to focus on one side.
"""

nbCodeInBlock:
  let scores = newArray(@[10'i32, 20, 30, 40])
  echo sum(scores), " ", mean(scores)
  let withNull = newArray(@[1'i32, 2, 3], mask = [false, true, false])
  echo count(withNull)
  echo count(withNull, newCountOptions(OnlyValid))
  echo count(withNull, newCountOptions(OnlyNull))

nbText: """
## Call any function by name

`call` looks up an Arrow kernel by name and runs it on `Datum` arguments.
Names and argument counts must match the kernel; `call("add", ...)` has no
wrapper helper, so this is how you reach it.
"""

nbCodeInBlock:
  let nums = newArray(@[1.0'f64, 4.0, 9.0])
  let roots = call("sqrt", newDatum(nums))
  echo toTyped[float64](roots.toArray()).toSeq
  let left = newArray(@[1'i32, 2])
  let right = newArray(@[10'i32, 20])
  let total = call("add", [newDatum(left), newDatum(right)])
  echo toTyped[int32](total.toArray()).toSeq

nbText: """
## Look up a function and its documentation

`find` returns a `Function` and raises `ValueError` if the name is unknown.
`execute` runs it on a list of `Datum` arguments; check `isScalar` or `isArray`
on the result before extracting the value.
"""

nbCodeInBlock:
  let fn = find("sum")
  echo fn.name, ": ", fn.doc.summary
  let total = fn.execute([newDatum(newArray(@[1'i32, 2, 3, 4]))])
  echo total.isScalar, " ", total.toScalar.getInt64()

nbText: """
## Pass options to a compute function

Kernels that have behaviour knobs take an options object. Convert
`CastOptions` to the base `FunctionOptions` with `toFunctionOptions` and pass
it to `call`; here truncating floats to integers is allowed explicitly.
"""

nbCodeInBlock:
  let input = newDatum(newArray(@[1.7'f64, 2.9]))
  var opts = newCastOptions()
  opts.toDataType = newGType(int32)
  opts.allowFloatTruncate = true
  let res = call("cast", input, options = opts.toFunctionOptions())
  echo toTyped[int32](res.toArray()).toSeq

nbText: """
## List available functions

`listFunctions` returns every registered kernel. The registration order is
not meaningful, so sort the names before printing; the exact names and count
depend on the Arrow version.
"""

nbCodeInBlock:
  var names = listFunctions().mapIt(it.name)
  names.sort()
  echo names.len, " functions"
  echo names.filterIt("sort" in it)

nbSave
