import nimib, nimibook
import ../cookbook_theme
import narrow
import std/[times, options]

nbInit(theme = useCookbook)

nbText: """
# Dates, Times and Durations

Arrow separates dates, timestamps, times of day, durations, and calendar
intervals into distinct types, each with its own array and builder. This
chapter starts with dates and timestamps, then covers times, durations, and
intervals. Values are stored as integers relative to an epoch or midnight, so
choose the unit deliberately.
"""

nbText: """
## Create dates

`Date32` counts days since 1970-01-01; `Date64` counts milliseconds since
the same epoch. Both convert to Nim `DateTime` with `toDateTime`, and format
with the `std/times` `format` proc.
"""

nbCodeInBlock:
  let day = newDate32(19723'i32)
  let stamp = newDate64(1705276800000'i64)
  echo day.toDays, " -> ", day.toDateTime().format("yyyy-MM-dd")
  echo stamp.toMs, " -> ", stamp.toDateTime().format("yyyy-MM-dd")

nbText: """
`toDays` and `toMs` return the stored integer, which is what you pass back
into `newDate32` or `newDate64`.

## Store dates in an array

Build a `Date32Array` with `Date32ArrayBuilder`. `appendNull` marks a missing
date; `[]` returns the raw day count and `$` prints the array as dates.
"""

nbCodeInBlock:
  var builder = newDate32ArrayBuilder()
  builder.append(newDate32(19723'i32))
  builder.appendNull()
  builder.append(newDate32(0'i32))
  let dates = builder.finish()
  echo "first day: ", dates[0]
  echo $dates

nbText: """
## Create timestamps with a unit and time zone

A `Timestamp` is a 64-bit integer plus a time unit (seconds, milliseconds,
microseconds, or nanoseconds) and a time zone name. The unit must match the
value you pass. The time zone is part of the array's data type.
"""

nbCodeInBlock:
  let ts = newTimestamp(1700000000'i64, GARROW_TIME_UNIT_SECOND, "UTC")
  echo ts.value, " ", ts.unit, " ", ts.tz
  echo ts.toDateTime().format("yyyy-MM-dd HH:mm:ss")
  let ms = newTimestamp(1700000000000'i64, GARROW_TIME_UNIT_MILLI, "UTC")
  echo ms.toDateTime().format("yyyy-MM-dd HH:mm:ss")

nbText: """
`toDateTime` converts using the timestamp's unit; check `unit` before
converting data from another source.

## Store timestamps in an array

`newTimestampArrayBuilder(unit, tz)` fixes the unit and time zone of the
array. Appending a `Timestamp` with a different unit or time zone raises
`ValueError`.
"""

nbCodeInBlock:
  let builderUnit = GARROW_TIME_UNIT_MILLI
  var builder = newTimestampArrayBuilder(builderUnit, "UTC")
  let at = newTimestamp(1700000000000'i64, builderUnit, "UTC")
  builder.append(at)
  let later = newTimestamp(1700086400000'i64, builderUnit, "UTC")
  builder.append(later)
  let stamps = builder.finish()
  echo stamps.len, " timestamps: ", stamps[0]
  echo $stamps

nbText: """
## Keep nulls in temporal arrays

Temporal builders have `appendNull`, and most also accept `Option[T]` so a
Nim optional maps straight to a null slot. Check nulls with `isNull`.
"""

nbCodeInBlock:
  var builder = newTimestampArrayBuilder(GARROW_TIME_UNIT_SECOND, "UTC")
  let at = newTimestamp(0'i64, GARROW_TIME_UNIT_SECOND, "UTC")
  builder.append(some(at))
  builder.append(none(Timestamp))
  builder.appendNull()
  builder.append(some(at))
  let stamps = builder.finish()
  echo stamps.len, " rows, nulls at 1 and 2: ",
    stamps.isNull(1), " ", stamps.isNull(2)
  echo $stamps

nbText: """
## Work with times of day

`Time32` counts seconds or milliseconds since midnight; `Time64` counts
microseconds or nanoseconds. Use `newTime32` for seconds and `newTime64` for
nanoseconds, and pass the matching unit to the array builder.
"""

nbCodeInBlock:
  let open = newTime32(3661'i32)
  echo $open, " (", open.toSeconds, " s)"
  let precise = newTime64(123456789'i64)
  echo $precise, " = ", precise.toMicros, " us"
  var builder = newTime64ArrayBuilder(GARROW_TIME_UNIT_NANO)
  builder.append(precise)
  let times = builder.finish()
  echo $times

nbText: """
A standalone `Time32` prints as hours:minutes:seconds and a `Time64` as whole
milliseconds. `Time64` arrays print as hours:minutes:seconds with fractions.

## Measure durations

`Duration` is a signed count of elapsed time in a chosen unit. `toNanos`
converts it to nanoseconds for arithmetic, and `toDuration` formats it.
Durations are not calendar intervals: a day is always 24 hours.
"""

nbCodeInBlock:
  let gap = newDuration(1500'i64, GARROW_TIME_UNIT_MILLI)
  echo $gap, " = ", gap.toNanos, " ns, ", gap.toDuration
  var builder = newDurationArrayBuilder(GARROW_TIME_UNIT_MILLI)
  builder.append(some(gap))
  builder.appendNull()
  let gaps = builder.finish()
  echo gaps.len, " durations, second null: ", gaps.isNull(1)
  echo $gaps

nbText: """
## Store intervals

Intervals represent calendar amounts that a single duration cannot: months
with uneven lengths, days plus milliseconds, or months, days and nanoseconds.
Each has its own builder and array type.
"""

nbCodeInBlock:
  var months = newMonthIntervalArrayBuilder()
  months.append(newMonthInterval(3'i32))
  let quarter = months.finish()
  echo $quarter
  var days = newDayTimeIntervalArrayBuilder()
  days.append(newDayTimeInterval(2'i32, 500'i32))
  days.appendNull()
  let span = days.finish()
  let first = span[0]
  echo first.days, " days ", first.millis, " ms, null second: ", span.isNull(1)
  echo $span
  var exact = newMonthDayNanoIntervalArrayBuilder()
  exact.append(newMonthDayNanoInterval(1'i32, 2'i32, 3'i64))
  echo $exact.finish()

nbText: """
The printed intervals use Arrow's shorthand: `3M`, `2d500ms`, and `1M2d3ns`.
For an exact decimal number of seconds, see [Decimals](decimal_types.html).
"""

nbSave
