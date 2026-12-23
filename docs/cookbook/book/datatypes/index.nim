import nimib, nimibook
import ../cookbook_theme

nbInit(theme = useCookbook)

nbText: """
# Data Types

How Arrow's types map to Nim. Read the first chapter for the overview, then
jump to the type you need.

* [Numbers, Strings and Binary](scalar_types.html): the type table, and
  everyday values.
* [Dates, Times and Durations](temporal_types.html): dates, timestamps with a
  time zone, times of day, intervals.
* [Decimals](decimal_types.html): exact numbers for money and measurements.
* [Lists, Structs and Maps](nested_types.html): columns whose values hold other
  values.
* [Dictionaries, Run-Ends and Unions](encoded_types.html): compact storage for
  repeated values, and columns of mixed types.
* [UUIDs and Tensors](extension_types.html): identifiers and multi-dimensional
  data.
"""
nbSave
