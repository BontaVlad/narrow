## ArrowTable — A columnar table of data.
##
## `ArrowTable` is a class for table. A table has zero or more
## `ChunkedArray`s and zero or more records. It is a sequence of
## `ChunkedArray` objects with a matching schema.

import std/[macros, options]
import ../core/[ffi, error, utils]
import ../types/[gtypes, glist]
import ../column/[primitive, metadata]
import ./batch

# ============================================================================
# ArrowTable
# ============================================================================

arcGObject:
  type ArrowTable* = object
    ## A columnar table of data with a schema and chunked columns.
    handle*: ptr GArrowTable

proc newArrowTableFromRecordBatches*(
    schema: Schema, recordBatches: openArray[ptr GArrowRecordBatch]
): ArrowTable =
  ## Creates a new `ArrowTable` from a schema and record batches.
  ## All record batches must match the given schema.
  if recordBatches.len == 0:
    result.handle = verify garrow_table_new_record_batches(schema.toPtr, nil, 0.gsize)
  else:
    result.handle = verify garrow_table_new_record_batches(
      schema.toPtr, addr recordBatches[0], recordBatches.len.gsize
    )

proc newArrowTableFromArrays*(
    schema: Schema, arrays: openArray[ptr GArrowArray]
): ArrowTable =
  ## Creates a new `ArrowTable` from a schema and arrays.
  ## Each array becomes a single-chunk column.
  if arrays.len == 0:
    result.handle = verify garrow_table_new_arrays(schema.toPtr, nil, 0.gsize)
  else:
    result.handle =
      verify garrow_table_new_arrays(schema.toPtr, addr arrays[0], arrays.len.gsize)

proc newArrowTableFromChunkedArrays*(
    schema: Schema, chunkedArrays: openArray[ptr GArrowChunkedArray]
): ArrowTable =
  ## Creates a new `ArrowTable` from a schema and chunked arrays.
  if chunkedArrays.len == 0:
    result.handle = verify garrow_table_new_chunked_arrays(schema.toPtr, nil, 0.gsize)
  else:
    result.handle = verify garrow_table_new_chunked_arrays(
      schema.toPtr, addr chunkedArrays[0], chunkedArrays.len.gsize
    )

template dispatchNewTable(
    schema: Schema, ptrs: openArray[ptr GArrowRecordBatch]
): ArrowTable =
  newArrowTableFromRecordBatches(schema, ptrs)

template dispatchNewTable(
    schema: Schema, ptrs: openArray[ptr GArrowArray]
): ArrowTable =
  newArrowTableFromArrays(schema, ptrs)

proc asArrayColumns(ptrs: seq[ptr GArrowArray]): seq[ptr GArrowArray] = ptrs

proc asArrayColumns(ptrs: seq[ptr GArrowRecordBatch]): seq[ptr GArrowRecordBatch] =
  ptrs

proc asArrayColumns(
    ptrs: seq[ptr GArrowChunkedArray]
): seq[ptr GArrowChunkedArray] =
  ptrs

proc asArrayColumns[T](ptrs: seq[T]): seq[ptr GArrowArray] =
  ## Nested array wrappers expose their own pointer types; Arrow treats them
  ## all as GArrowArray.
  for p in ptrs:
    result.add cast[ptr GArrowArray](p)

template dispatchNewTable(
    schema: Schema, ptrs: openArray[ptr GArrowChunkedArray]
): ArrowTable =
  newArrowTableFromChunkedArrays(schema, ptrs)

macro newArrowTable*(schema: Schema, args: varargs[typed]): ArrowTable =
  ## Creates a new `ArrowTable` from a schema and either:
  ## - `RecordBatch` objects
  ## - `Array[T]` objects (can be mixed types)
  ## - `ChunkedArray[T]` objects (can be mixed types)
  ## - `seq` of any of the above (e.g. `seq[RecordBatch]`)
  if args.len == 0:
    error("newArrowTable requires at least one argument after schema")

  var parts: seq[NimNode] = @[]

  for arg in args:
    let argType = arg.getType()
    let isSeq =
      argType.kind == nnkBracketExpr and argType.len > 0 and argType[0].kind == nnkSym and
      argType[0].strVal == "seq"

    if isSeq:
      # Map toPtr over every element, inferring the pointer type from the
      # element type so we don't hard-code it here.
      parts.add quote do:
        asArrayColumns((
          block:
            var tmp: seq[typeof(`arg`[0].toPtr)] = @[]
            for item in `arg`:
              tmp.add(item.toPtr)
            tmp
        ))
    else:
      parts.add quote do:
        asArrayColumns(@[`arg`.toPtr])

  # Fold all parts into one seq expression via `&`
  var seqExpr = parts[0]
  for i in 1 ..< parts.len:
    let part = parts[i]
    seqExpr = quote:
      `seqExpr` & `part`

  result = quote:
    dispatchNewTable(`schema`, `seqExpr`)

macro newArrowTable*(rows: typed): ArrowTable =
  ## Creates a new `ArrowTable` from a sequence of named tuples.
  let rowsType = rows.getTypeInst()

  if rowsType.kind != nnkBracketExpr or rowsType.len < 2:
    error("Expected seq of tuples, got: " & rowsType.repr, rows)

  let elemType = rowsType[1]

  var fieldInfo: seq[tuple[name: string, typ: NimNode]] = @[]

  if elemType.kind == nnkTupleTy:
    for identDef in elemType:
      if identDef.kind == nnkIdentDefs and identDef.len >= 2:
        let nameNode = identDef[0]
        let typeNode = identDef[1]

        if nameNode.kind == nnkSym:
          fieldInfo.add(($nameNode, typeNode))
        else:
          error("Expected named tuple field, got: " & nameNode.repr, rows)
  else:
    error(
      "Expected named tuple type (tuple[field: Type, ...]), got: " & elemType.repr, rows
    )

  if fieldInfo.len == 0:
    error("No fields found in tuple type. Anonymous tuples are not supported.", rows)

  result = newStmtList()

  let dataSym = genSym(nskLet, "data")
  result.add newLetStmt(dataSym, rows)

  let checkEmpty = quote:
    if `dataSym`.len == 0:
      raise newException(ValueError, "Cannot create ArrowTable from empty data")
  result.add checkEmpty

  let schemaFieldsSym = genSym(nskVar, "schemaFields")
  result.add newVarStmt(
    schemaFieldsSym,
    quote do:
      newSeq[Field](),
  )

  for (name, typ) in fieldInfo:
    let nameLit = newLit(name)
    let fieldStmt = quote:
      `schemaFieldsSym`.add(newField[`typ`](`nameLit`))
    result.add fieldStmt

  let schemaSym = genSym(nskLet, "schema")
  result.add newLetStmt(
    schemaSym,
    quote do:
      newSchema(`schemaFieldsSym`),
  )

  let chunkedArraysSym = genSym(nskVar, "chunkedArrays")
  result.add newVarStmt(
    chunkedArraysSym,
    quote do:
      newSeq[ptr GArrowChunkedArray](),
  )

  for (name, typ) in fieldInfo:
    let fieldName = ident(name)
    let colSym = genSym(nskVar, "colData")
    let arrSym = genSym(nskLet, "arr")
    let chunkedSym = genSym(nskLet, "chunkedArray")

    let newSeqCall = newNimNode(nnkCall).add(
        newNimNode(nnkBracketExpr).add(bindSym"newSeq", typ),
        newDotExpr(dataSym, ident"len"),
      )
    result.add newVarStmt(colSym, newSeqCall)

    let rowIdxSym = genSym(nskForVar, "rowIdx")
    let rowLoop = newNimNode(nnkForStmt)
    rowLoop.add rowIdxSym
    rowLoop.add newNimNode(nnkInfix).add(
      ident"..<", newLit(0), newDotExpr(dataSym, ident"len")
    )
    let rowLoopBody = newStmtList()
    let assignStmt = newAssignment(
      newNimNode(nnkBracketExpr).add(colSym, rowIdxSym),
      newDotExpr(newNimNode(nnkBracketExpr).add(dataSym, rowIdxSym), fieldName),
    )
    rowLoopBody.add assignStmt
    rowLoop.add rowLoopBody
    result.add rowLoop

    result.add newLetStmt(arrSym, newCall(bindSym"newArray", colSym))

    let chunkedCall = newNimNode(nnkCall).add(
        newNimNode(nnkBracketExpr).add(bindSym"newChunkedArray", typ),
        newNimNode(nnkBracket).add(arrSym),
      )
    result.add newLetStmt(chunkedSym, chunkedCall)

    result.add newCall(
      newDotExpr(chunkedArraysSym, ident"add"), newDotExpr(chunkedSym, ident"toPtr")
    )

  result.add quote do:
    newArrowTableFromChunkedArrays(`schemaSym`, `chunkedArraysSym`)

proc newArrowTable*(handle: ptr GArrowTable): ArrowTable =
  ## Creates an `ArrowTable` from an existing `GArrowTable` pointer.
  result.handle = handle

proc `$`*(tbl: ArrowTable): string =
  ## Returns a formatted string representation of the table content.
  let cstr = verify garrow_table_to_string(tbl.handle)
  result = $newGString(cstr, owned = true)

proc isValid*(tbl: ArrowTable): bool {.inline.} =
  ## Returns `true` if the table handle is non-nil.
  tbl.handle != nil

proc schema*(tbl: ArrowTable): Schema =
  ## Returns the schema of the table.
  let handle = garrow_table_get_schema(tbl.handle)
  result = newSchema(handle)

proc nColumns*(tbl: ArrowTable): int {.inline.} =
  ## Returns the number of columns in the table.
  garrow_table_get_n_columns(tbl.handle).int

proc nRows*(tbl: ArrowTable): int64 {.inline.} =
  ## Returns the number of rows in the table.
  garrow_table_get_n_rows(tbl.handle).int64

proc addColumn*(
    tbl: ArrowTable, idx: int, field: Field, column: ChunkedArray
): ArrowTable =
  ## Returns a newly allocated `ArrowTable` with a new column inserted at
  ## the given index, or raises on error.
  let handle =
    verify garrow_table_add_column(tbl.handle, idx.guint, field.toPtr, column.toPtr)
  result = newArrowTable(handle)

proc removeColumn*(tbl: ArrowTable, idx: int): ArrowTable =
  ## Returns a newly allocated `ArrowTable` without the column at the
  ## given index, or raises on error.
  let handle = verify garrow_table_remove_column(tbl.handle, idx.guint)
  result = newArrowTable(handle)

proc removeColumn*(tbl: ArrowTable, key: string): ArrowTable =
  ## Returns a newly allocated `ArrowTable` without the named column.
  ## Raises `KeyError` if the column does not exist.
  let idx = tbl.schema.getFieldIndex(key)
  result = tbl.removeColumn(idx)

proc replaceColumn*(
    tbl: ArrowTable, idx: int, field: Field, column: ChunkedArray
): ArrowTable =
  ## Returns a newly allocated `ArrowTable` with the column at the given
  ## index replaced by the new field and data, or raises on error.
  let handle =
    verify garrow_table_replace_column(tbl.handle, idx.guint, field.toPtr, column.toPtr)
  result = newArrowTable(handle)

proc equal*(a, b: ArrowTable): bool {.inline.} =
  ## Returns `true` if both tables have the same data.
  garrow_table_equal(a.handle, b.handle).bool

proc `==`*(a, b: ArrowTable): bool {.inline.} =
  ## Compares two tables for equality.
  a.equal(b)

proc equalMetadata*(a, b: ArrowTable, checkMetadata: bool): bool {.inline.} =
  ## Returns `true` if both tables have the same data. If
  ## `checkMetadata` is `true`, metadata is also compared.
  garrow_table_equal_metadata(a.handle, b.handle, checkMetadata.gboolean).bool

proc slice*(tbl: ArrowTable, offset, length: int64): ArrowTable =
  ## Returns a sub-table covering the range from `offset` to
  ## `offset + length`. The sub-table shares data with the original.
  if offset notin 0'i64 .. tbl.nRows.int64 or length < 0:
    raise newException(IndexDefect, "slice " & $offset & "+" & $length & " not in 0 .. " & $tbl.nRows)
  let handle = garrow_table_slice(tbl.handle, offset.gint64, length.gint64)
  result = newArrowTable(handle)

proc combineChunks*(tbl: ArrowTable): ArrowTable =
  ## Returns a new table with each column's chunks combined into a
  ## single chunk, or raises on error.
  let handle = verify garrow_table_combine_chunks(tbl.handle)
  result = newArrowTable(handle)

# verify in some cases checks for bool, we need to manually handle the error here
proc validate*(tbl: ArrowTable): bool =
  ## Performs a cheap validation of the table. Returns `true` on success,
  ## `false` on error.
  var err: ptr GError
  result = garrow_table_validate(tbl.handle, addr err).bool
  if not isNil(err):
    g_error_free(err)

# verify in some cases checks for bool, we need to manually handle the error here
proc validateFull*(tbl: ArrowTable): bool =
  ## Performs an extensive validation of the table. Returns `true` on
  ## success, `false` on error.
  var err: ptr GError
  result = garrow_table_validate_full(tbl.handle, addr err).bool
  if not isNil(err):
    g_error_free(err)

proc concatenate*(tbl: ArrowTable, others: openArray[ArrowTable]): ArrowTable =
  ## Concatenates this table with the given tables vertically and returns
  ## the result, or raises on error.
  var tableList = newGList[ptr GArrowTable]()
  for other in others:
    tableList.append(other.toPtr)

  let options = garrow_table_concatenate_options_new()
  defer:
    g_object_unref(options)

  let handle = verify garrow_table_concatenate(tbl.handle, tableList.toPtr, options)
  result = newArrowTable(handle)

proc readAll*(reader: RecordBatchReader): ArrowTable =
  ## Reads all record batches from a reader and returns them as a table.
  let handle = verify garrow_record_batch_reader_read_all(reader.toPtr)
  result = newArrowTable(handle)

iterator batches*(reader: RecordBatchReader): RecordBatch =
  ## Iterates over all record batches from the reader.
  while true:
    let handle = verify garrow_record_batch_reader_read_next_record_batch(reader.toPtr)
    if isNil(handle):
      break
    yield newRecordBatch(handle)

proc newRecordBatchReader*(table: ArrowTable): RecordBatchReader =
  ## Creates a record batch reader from an `ArrowTable`.
  result.handle =
    cast[ptr GArrowRecordBatchReader](garrow_table_batch_reader_new(table.toPtr))

# Column cache. `garrow_table_get_column_data` returns a new
# GArrowChunkedArray wrapper on every call, so per-row access would rebuild
# each column's chunk index every time. The table keeps one handle per
# column, filled on first use and attached as qdata; GLib frees them with the
# table. Plain C memory and calls only, so any thread may release it.

type ColumnCache = object
  n: int
  cols: ptr UncheckedArray[ptr GArrowChunkedArray] ## owned; nil until used

let columnCacheQuark = g_quark_from_static_string("narrow-column-cache")

proc freeColumnCache(p: gpointer) {.cdecl, gcsafe, raises: [].} =
  let cache = cast[ptr ColumnCache](p)
  for k in 0 ..< cache.n:
    if not cache.cols[k].isNil:
      g_object_unref(cache.cols[k])
  g_free(cache.cols)
  g_free(p)

proc columnHandle(tbl: ArrowTable, idx: int): ptr GArrowChunkedArray =
  ## Borrowed handle of column `idx`: the same object on every call.
  let obj = cast[ptr GObject](tbl.handle)
  var cache = cast[ptr ColumnCache](g_object_get_qdata(obj, columnCacheQuark))
  if cache.isNil:
    let fresh = cast[ptr ColumnCache](g_malloc0(sizeof(ColumnCache).gsize))
    fresh.n = garrow_table_get_n_columns(tbl.handle).int
    fresh.cols = cast[ptr UncheckedArray[ptr GArrowChunkedArray]](
      g_malloc0((max(fresh.n, 1) * sizeof(pointer)).gsize)
    )
    if g_object_replace_qdata(obj, columnCacheQuark, nil, fresh, freeColumnCache, nil) != 0:
      cache = fresh
    else:
      freeColumnCache(fresh)
      cache = cast[ptr ColumnCache](g_object_get_qdata(obj, columnCacheQuark))
  if idx < 0 or idx >= cache.n:
    raise newException(IndexDefect, "Column index out of bounds: " & $idx)
  result = atomicLoadN(cache.cols[idx].addr, ATOMIC_ACQUIRE)
  if result.isNil:
    let fresh = garrow_table_get_column_data(tbl.handle, idx.gint)
    var expected: ptr GArrowChunkedArray = nil
    if atomicCompareExchangeN(
      cache.cols[idx].addr, expected.addr, fresh, false, ATOMIC_ACQ_REL, ATOMIC_ACQUIRE
    ):
      result = fresh
    else:
      g_object_unref(fresh)
      result = expected

proc columnRef[T](tbl: ArrowTable, idx: int): ChunkedArray[T] =
  newChunkedArray[T](cast[ptr GArrowChunkedArray](g_object_ref(tbl.columnHandle(idx))))

proc getColumnData*[T](tbl: ArrowTable, idx: int): ChunkedArray[T] =
  ## Returns the data of the `idx`-th column as a `ChunkedArray[T]`.
  ## In debug mode, the column type is checked against `T`.
  when defined(debug):
    let schema = tbl.schema
    let field = schema.getField(idx)
    let dataType = field.dataType
    dataType.checkType(T)

  result = tbl.columnRef[:T](idx)

proc `[]`*(tbl: ArrowTable, idx: int): ChunkedArray[Untyped] =
  ## Returns the data of the `idx`-th column.
  result = tbl.columnRef[:Untyped](idx)

proc `[]`*(tbl: ArrowTable, idx: int, T: typedesc): ChunkedArray[T] =
  ## Returns the data of the `idx`-th column typed as `ChunkedArray[T]`.
  result = getColumnData[T](tbl, idx)

proc `[]`*(tbl: ArrowTable, key: string): ChunkedArray[Untyped] =
  ## Returns the data of the named column.
  ## Raises `KeyError` if the column does not exist.
  let schema = tbl.schema
  let idx = schema.getFieldIndex(key)
  result = tbl.columnRef[:Untyped](idx)

proc `[]`*(tbl: ArrowTable, key: string, T: typedesc): ChunkedArray[T] =
  ## Returns the data of the named column typed as `ChunkedArray[T]`.
  ## Raises `KeyError` if the column does not exist.
  let schema = tbl.schema
  let idx = schema.getFieldIndex(key)
  result = getColumnData[T](tbl, idx)

iterator keys*(tbl: ArrowTable): string =
  ## Iterates over the names of all columns in the table.
  for field in tbl.schema:
    yield field.name

iterator columns*(tbl: ArrowTable): Field =
  ## Iterates over the fields of all columns in the table.
  for field in tbl.schema:
    yield field

proc isNull*(tbl: ArrowTable, rowIdx: int, colIdx: int): bool =
  ## Returns `true` if the value at the given row and column is null.
  ## Raises `IndexDefect` if indices are out of bounds.
  if rowIdx < 0 or rowIdx >= tbl.nRows:
    raise newException(IndexDefect, "Row index out of bounds: " & $rowIdx)
  if colIdx < 0 or colIdx >= tbl.nColumns:
    raise newException(IndexDefect, "Column index out of bounds: " & $colIdx)

  result = tbl.columnRef[:Untyped](colIdx).isNull(rowIdx)

proc isNull*(tbl: ArrowTable, rowIdx: int, colName: string): bool =
  ## Returns `true` if the value at the given row and named column is null.
  let schema = tbl.schema
  let colIdx = schema.getFieldIndex(colName)
  result = tbl.isNull(rowIdx, colIdx)

proc isValid*(tbl: ArrowTable, rowIdx: int, colIdx: int): bool {.inline.} =
  ## Returns `true` if the value at the given row and column is non-null.
  result = not tbl.isNull(rowIdx, colIdx)

proc isValid*(tbl: ArrowTable, rowIdx: int, colName: string): bool {.inline.} =
  ## Returns `true` if the value at the given row and named column is non-null.
  result = not tbl.isNull(rowIdx, colName)

proc tryGet*[T](tbl: ArrowTable, rowIdx: int, colIdx: int): Option[T] =
  ## Returns the value at the given row and column as an `Option[T]`.
  ## Returns `none(T)` if the indices are out of bounds or the value is null.
  if rowIdx < 0 or rowIdx >= tbl.nRows or colIdx < 0 or colIdx >= tbl.nColumns:
    return none(T)

  let colData = getColumnData[T](tbl, colIdx)
  if colData.isNull(rowIdx):
    return none(T)

  result = some(colData[rowIdx])

proc tryGet*[T](tbl: ArrowTable, rowIdx: int, colName: string): Option[T] =
  ## Returns the value at the given row and named column as an `Option[T]`.
  ## Returns `none(T)` if the row is out of bounds, the column does not
  ## exist, or the value is null.
  if rowIdx < 0 or rowIdx >= tbl.nRows:
    return none(T)

  let colIdx = garrow_schema_get_field_index(tbl.schema.toPtr, colName.cstring).int
  if colIdx < 0: # missing column; getFieldIndex would raise KeyError
    return none(T)

  result = tryGet[T](tbl, rowIdx, colIdx)

type TableRow* = object ## Represents a single row in an `ArrowTable` for iteration.
  table*: ArrowTable
  index*: int

proc len*(row: TableRow): int {.inline.} =
  ## Returns the number of columns in the row.
  result = row.table.nColumns

proc isNull*(row: TableRow, idx: int): bool =
  ## Returns `true` if the value at the given column index in this row is null.
  result = row.table.isNull(row.index, idx)

proc isValid*(row: TableRow, idx: int): bool {.inline.} =
  ## Returns `true` if the value at the given column index in this row is non-null.
  result = not row.isNull(idx)

proc `$`*(row: TableRow): string =
  ## Returns a string representation of the row.
  let one = row.table.slice(row.index.int64, 1)
  var cols = newSeq[ptr GArrowArray](one.nColumns)
  for i in 0 ..< one.nColumns:
    let column = garrow_table_get_column_data(one.toPtr, i.gint)
    cols[i] = verify garrow_chunked_array_combine(column)
    g_object_unref(column)
  result = rowToString(row.index, cols)
  for col in cols:
    g_object_unref(col)

iterator items*(tbl: ArrowTable): TableRow =
  ## Iterates over all rows in the table as `TableRow` objects.
  for i in 0 ..< tbl.nRows:
    yield TableRow(table: tbl, index: i.int)

proc nNulls*(tbl: ArrowTable): int64 =
  ## Returns the total number of null values in the table.
  result = 0
  for i in 0 ..< tbl.nColumns:
    result += tbl[i].nNulls
