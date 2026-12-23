import nimib, nimibook
import ../cookbook_theme
import narrow

nbInit(theme = useCookbook)

nbText: """
# Decimals

Binary floating point cannot represent values like 0.10 exactly, so sums of
money drift. Arrow decimals store an exact unscaled integer plus a precision
(the total number of digits) and a scale (digits after the decimal point).
This chapter shows creating values, arithmetic, rescaling, building arrays,
and choosing between the four decimal widths.
"""

nbText: """
## Create exact decimal values

`newDecimal128("123.45")` strips the decimal point and stores the raw
integer 12345. `$` prints that raw integer; the scale is not attached to the
value, only to a data type or array. Use `toInt` for the unscaled integer.
"""

nbCodeInBlock:
  let price = newDecimal128("123.45")
  let count = newDecimal128(42'i64)
  echo $price, " raw, ", $count, " raw"
  echo price.toInt, " bytes: ", price.toBytes.len

nbText: """
`Decimal128` holds 16 bytes, which fits up to 38 decimal digits. Pass a
value already aligned to your scale, or use `toStringScale` on Decimal32 and
Decimal64 to format a scaled value.

## Do arithmetic and compare

`+`, `-`, `*`, `/`, `<`, `==`, `abs`, and `negate` work on the unscaled
integers. They assume operands share a scale and return a raw result without
a scale.
"""

nbCodeInBlock:
  let a = newDecimal128("12.34")
  let b = newDecimal128("0.50")
  echo $(a + b), " ", $(a - b), " ", $(a * b)
  echo a > b, " ", a == newDecimal128("12.34")
  let debt = newDecimal128("7")
  echo $debt.negate, " ", $(newDecimal128("-7").abs)

nbText: """
These raw results are 1284, 1184, and 61700. At scale 2 the sum 1284 means
12.84, while the product 61700 needs scale 4 to mean 6.1700; the operators
never attach a scale to what they return.

## Change the scale

`rescale(value, originalScale, newScale)` converts a raw value from one
scale to another. Going from scale 0 to 2 multiplies by 100. On Decimal64,
`toStringScale` formats the raw integer with a scale for display.
"""

nbCodeInBlock:
  let raw = newDecimal64("12345")
  echo $raw, " at scale 2 is ", raw.toStringScale(2)
  let rescaled = raw.rescale(2, 3)
  echo $rescaled, " at scale 3 is ", rescaled.toStringScale(3)
  echo $raw.rescale(0, 2)

nbText: """
## Build an array of decimals

`newDecimal128ArrayBuilder(precision, scale)` fixes both settings for the
finished array. Appending a string strips its decimal point, so values are
interpreted using the array's scale. `formatValue` prints a slot with that
scale, and `isNull` protects null slots.
"""

nbCodeInBlock:
  var builder = newDecimal128ArrayBuilder(10, 2)
  builder.append("123.45")
  builder.appendNull()
  builder.append("-0.05")
  let amounts = builder.finish()
  echo amounts.len, " rows, precision=", amounts.precision,
    " scale=", amounts.scale
  for i in 0 ..< amounts.len:
    if amounts.isNull(i):
      echo i, ": null"
    else:
      echo i, ": ", amounts.formatValue(i)
  echo $amounts[0], " raw"

nbText: """
Reading `amounts[0]` returns a `Decimal128` with raw value 12345; use
`formatValue` when you want the decimal point placed according to the scale.
Calling `formatValue` on a null slot still prints a number, so test `isNull`
first.

## Store compact decimals with 32 or 64 bits

When 9 or 18 digits are enough, `Decimal32Array` and `Decimal64Array`
halve or quarter the storage of `Decimal128`. Builders append raw integers
or strings, and `formatValue` interprets each slot with the array's scale.
"""

nbCodeInBlock:
  var small = newDecimal32ArrayBuilder(8, 2)
  small.append("99.99")
  let prices = small.finish()
  echo prices.len, " price: ", prices.formatValue(0), " raw=", $prices[0]
  var medium = newDecimal64ArrayBuilder(18, 4)
  medium.append(15000'i64)
  medium.appendNull()
  let amounts = medium.finish()
  echo amounts.len, " rows: ", amounts.formatValue(0)
  echo "second is null: ", amounts.isNull(1)

nbText: """
## Pick the decimal width

The four widths share most of their API; `Decimal256` has no `toInt`. Choose
the smallest one whose maximum precision covers your largest value, since
wider values cost more memory.
`maxPrecision` returns the limit for the 32-bit and 64-bit data types.
"""

nbCodeInBlock:
  echo "decimal32 max=", Decimal32DataType.maxPrecision
  echo "decimal64 max=", Decimal64DataType.maxPrecision
  let d32 = newDecimal32DataType(8, 2)
  let d128 = newDecimal128DataType(38, 10)
  echo d32.precision, "/", d32.scale, " decimal32, ",
    d128.precision, "/", d128.scale, " decimal128"

nbText: """
The limits are 9 digits in 4 bytes (`Decimal32`), 18 in 8 bytes
(`Decimal64`), 38 in 16 bytes (`Decimal128`), and 76 in 32 bytes
(`Decimal256`).

## Handle values wider than 128 bits

`Decimal256` holds up to 76 digits in 32 bytes. It has the same constructors
and `+`, `-`, `*`, `/` operators as the other widths, plus `toBytes` for the
32-byte representation.
"""

nbCodeInBlock:
  let huge = newDecimal256("99999999999999999999999999999999999999")
  let two = newDecimal256(2'i64)
  echo $huge
  echo $(huge * two)
  echo $(huge - two)
  echo huge.toBytes.len, " bytes"

nbSave
