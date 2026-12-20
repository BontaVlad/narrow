## Sorting and selection (take) operations.
##
## `sortIndices` returns the indices that would sort an array or table.
## `take` selects elements by index. `sortBy` combines both for convenient
## table sorting by column name.
import ../core/[ffi, error, utils]
import ../types/[gtypes, glist]
import ../column/primitive
import ../tabular/[table, batch]

# ============================================================================
# Type Definitions
# ============================================================================

type SortOrder* = enum ## Sort direction: `Ascending` or `Descending`.
  Ascending = GARROW_SORT_ORDER_ASCENDING
  Descending = GARROW_SORT_ORDER_DESCENDING

arcGObject:
  type
    SortKey* = object ## A column name and sort order pair.
      handle*: ptr GArrowSortKey

    SortOptions* = object ## Options for multi-key sorting.
      handle*: ptr GArrowSortOptions

    TakeOptions* = object ## Options for the take operation.
      handle*: ptr GArrowTakeOptions

# ============================================================================
# Constructors
# ============================================================================

proc newSortKey*(name: string, order: SortOrder = Ascending): SortKey =
  ## Create a sort key from a column name and optional sort order.
  when arrowAtLeast(25, 0):
    # AtEnd is what Arrow GLib 24 does, where nulls cannot be placed per key.
    let handle = verify garrow_sort_key_new(
      name.cstring, order.GArrowSortOrder, GARROW_NULL_PLACEMENT_AT_END
    )
  else:
    let handle = verify garrow_sort_key_new(name.cstring, order.GArrowSortOrder)
  result.handle = handle

proc newSortOptions*(keys: openArray[SortKey]): SortOptions =
  var keyList = newGList[ptr GArrowSortKey]()
  for key in keys:
    keyList.append(key.handle)
  let handle = garrow_sort_options_new(keyList.toPtr)
  if isNil(handle):
    raise newException(IOError, "Failed to create SortOptions")
  result.handle = handle

proc newTakeOptions*(): TakeOptions =
  let handle = garrow_take_options_new()
  if isNil(handle):
    raise newException(IOError, "Failed to create TakeOptions")
  result.handle = handle

# ============================================================================
# sortIndices
# ============================================================================

proc sortIndices*[T](arr: Array[T], order: SortOrder = Ascending): Array[uint64] =
  ## Return indices that would sort the array in the given order.
  ##
  ## Example:
  ##   .. code-block:: nim
  ##     let arr = newArray(@[3'i32, 1, 2])
  ##     let idx = sortIndices(arr)        # [1, 2, 0]
  ##     let sorted = take(arr, idx)       # [1, 2, 3]
  let handle = verify garrow_array_sort_indices(arr.toPtr, order.GArrowSortOrder)
  result = newArray[uint64](cast[ptr GArrowArray](handle))

proc sortIndices*(table: ArrowTable, keys: openArray[SortKey]): Array[uint64] =
  ## Return indices that would sort the table by the given sort keys.
  ##
  ## Example:
  ##   .. code-block:: nim
  ##     let idx = sortIndices(table, @[newSortKey("age", Ascending)])
  ##     let sorted = take(table, idx)
  let options = newSortOptions(keys)
  let handle = verify garrow_table_sort_indices(table.toPtr, options.toPtr)
  result = newArray[uint64](cast[ptr GArrowArray](handle))

# ============================================================================
# take
# ============================================================================

proc take*[T](arr: Array[T], indices: Array[uint64]): Array[T] =
  ## Return a new array with elements selected by the given indices.
  ##
  ## Example:
  ##   .. code-block:: nim
  ##     let arr = newArray(@[10'i32, 20, 30])
  ##     let result = take(arr, newArray(@[2'u64, 0, 1]))
  ##     # result == [30, 10, 20]
  let options = newTakeOptions()
  let handle = verify garrow_array_take(arr.toPtr, indices.toPtr, options.toPtr)
  result = newArray[T](handle)

proc take*(table: ArrowTable, indices: Array[uint64]): ArrowTable =
  ## Return a new table with rows selected by the given indices.
  let options = newTakeOptions()
  let handle = verify garrow_table_take(table.toPtr, indices.toPtr, options.toPtr)
  result = newArrowTable(handle)

# ============================================================================
# Convenience: sortBy
# ============================================================================

proc sortBy*(table: ArrowTable, keys: openArray[(string, SortOrder)]): ArrowTable =
  ## Sort a table by the given column names and orders.
  var sortKeys = newSeq[SortKey](keys.len)
  for i, (name, order) in keys:
    sortKeys[i] = newSortKey(name, order)
  let indices = sortIndices(table, sortKeys)
  result = take(table, indices)

# ============================================================================
# RecordBatch sort / take
# ============================================================================

proc sortIndices*(rb: RecordBatch, keys: openArray[SortKey]): Array[uint64] =
  ## Return indices that would sort the record batch by the given sort keys.
  ensureComputeInitialized()
  let options = newSortOptions(keys)
  let handle = verify garrow_record_batch_sort_indices(rb.toPtr, options.toPtr)
  result = newArray[uint64](cast[ptr GArrowArray](handle))

proc take*(rb: RecordBatch, indices: Array[uint64]): RecordBatch =
  ## Return a new record batch with rows selected by the given indices.
  ensureComputeInitialized()
  let options = newTakeOptions()
  let handle = verify garrow_record_batch_take(rb.toPtr, indices.toPtr, options.toPtr)
  result = newRecordBatch(handle)

proc sortBy*(rb: RecordBatch, keys: openArray[(string, SortOrder)]): RecordBatch =
  ## Sort a record batch by the given column names and orders.
  var sortKeys = newSeq[SortKey](keys.len)
  for i, (name, order) in keys:
    sortKeys[i] = newSortKey(name, order)
  let indices = sortIndices(rb, sortKeys)
  result = take(rb, indices)

# ============================================================================
# Direct Array-Level Sort / Filter (no compute init)
# ============================================================================

proc sortToIndices*[T](arr: Array[T]): Array[uint64] =
  ## Return indices that would sort the array (Acero sort-to-indices).
  let handle = verify garrow_array_sort_to_indices(arr.toPtr)
  result = newArray[uint64](cast[ptr GArrowArray](handle))

proc takeChunkedArray*[T](
    arr: Array[T],
    indices: ChunkedArray[uint64],
    options: TakeOptions = newTakeOptions(),
): ChunkedArray[Untyped] =
  let rawHandle =
    verify garrow_array_take_chunked_array(arr.toPtr, indices.toPtr, options.toPtr)
  newChunkedArray[Untyped](rawHandle)
