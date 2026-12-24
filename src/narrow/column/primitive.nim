## Typed Arrow arrays, array builders, and chunked arrays.
##
## This module provides `Array[T]`, `ArrayBuilder[T]`, and `ChunkedArray[T]` —
## the core columnar data structures used throughout narrow. All arrays are
## immutable; use `ArrayBuilder` to construct them.
import std/[options, strformat]
import ../core/[ffi, error, utils]
import ../types/[gtypes, glist]
import ./buffer

# ============================================================================
# Array Types
# ============================================================================

type
  ArrayBuilder*[T: ArrowValue] = object
    ## Builder for constructing typed Arrow arrays. Append values one at a time or in bulk, then call `finish()` to produce an immutable `Array`.
    handle: ptr GArrowArrayBuilder

  Array*[T: ArrowValue = Untyped] = object
    ## An immutable, typed Arrow array. Element type `T` is inferred at construction. Use `[]` for element access, `len` for length.
    handle: ptr GArrowArray

func toPtr*[T](b: ArrayBuilder[T]): ptr GArrowArrayBuilder {.inline.} =
  b.handle

func toPtr*[T](a: Array[T]): ptr GArrowArray {.inline.} =
  a.handle

proc `=destroy`*[T](builder: ArrayBuilder[T]) =
  if not isNil(builder.handle):
    g_object_unref(builder.handle)

proc `=wasMoved`*[T](builder: var ArrayBuilder[T]) =
  builder.handle = nil

proc `=dup`*[T](builder: ArrayBuilder[T]): ArrayBuilder[T] =
  result.handle = builder.handle
  if not isNil(builder.handle):
    discard g_object_ref(builder.handle)

proc `=copy`*[T](dest: var ArrayBuilder[T], src: ArrayBuilder[T]) =
  if dest.handle != src.handle:
    if not isNil(dest.handle):
      g_object_unref(dest.handle)
    dest.handle = src.handle
    if not isNil(dest.handle):
      discard g_object_ref(dest.handle)

proc `=destroy`*[T](ar: Array[T]) =
  if not isNil(ar.handle):
    g_object_unref(ar.handle)

proc `=wasMoved`*[T](ar: var Array[T]) =
  ar.handle = nil

proc `=dup`*[T](ar: Array[T]): Array[T] =
  result.handle = ar.handle
  if not isNil(ar.handle):
    discard g_object_ref(ar.handle)

proc `=copy`*[T](dest: var Array[T], src: Array[T]) =
  if dest.handle != src.handle:
    if not isNil(dest.handle):
      g_object_unref(dest.handle)
    dest.handle = src.handle
    if not isNil(dest.handle):
      discard g_object_ref(dest.handle)

proc toUntyped*[T: ArrowValue](arr: Array[T]): Array[Untyped] =
  ## Convert a typed Array to untyped, sharing the same handle with its own reference.
  result.handle = arr.handle
  if not isNil(result.handle):
    discard g_object_ref(result.handle)

proc dataType*(arr: Array): GADType =
  ## Returns the logical data type of the array.
  result = newGType(garrow_array_get_value_data_type(arr.handle))

# ============================================================================
# Array Builders
# ============================================================================

proc newArrayBuilder*[T](builderPtr: ptr GArrowArrayBuilder): ArrayBuilder[T] =
  ## Wrap an existing C builder handle.
  result.handle = cast[ptr GArrowArrayBuilder](builderPtr)

proc newArrayBuilder*[T](): ArrayBuilder[T] =
  ## Create a new empty array builder for type `T`.
  var handle: gpointer

  when T is bool:
    handle = garrow_boolean_array_builder_new()
  elif T is int8:
    handle = garrow_int8_array_builder_new()
  elif T is uint8:
    handle = garrow_uint8_array_builder_new()
  elif T is int16:
    handle = garrow_int16_array_builder_new()
  elif T is uint16:
    handle = garrow_uint16_array_builder_new()
  elif T is int32:
    handle = garrow_int32_array_builder_new()
  elif T is uint32:
    handle = garrow_uint32_array_builder_new()
  elif T is int64 or T is int:
    handle = garrow_int64_array_builder_new()
  elif T is uint64 or T is uint:
    handle = garrow_uint64_array_builder_new()
  elif T is float32:
    handle = garrow_float_array_builder_new()
  elif T is float64:
    handle = garrow_double_array_builder_new()
  elif T is string:
    handle = garrow_string_array_builder_new()
  elif T is seq[byte]:
    handle = garrow_binary_array_builder_new()
  else:
    static:
      doAssert false, "Unsupported type for ArrayBuilder"

  if isNil(handle):
    raise newException(OperationError, "Error creating the builder")

  result.handle = cast[ptr GArrowArrayBuilder](handle)

proc append*[T](builder: ArrayBuilder[T], val: sink T) =
  when T is bool:
    verify(
      garrow_boolean_array_builder_append_value(
        cast[ptr GArrowBooleanArrayBuilder](builder.handle),
        if val: 1.gboolean else: 0.gboolean,
      )
    )
  elif T is int8:
    verify(
      garrow_int8_array_builder_append_value(
        cast[ptr GArrowInt8ArrayBuilder](builder.handle), val
      )
    )
  elif T is uint8:
    verify(
      garrow_uint8_array_builder_append_value(
        cast[ptr GArrowUInt8ArrayBuilder](builder.handle), val
      )
    )
  elif T is int16:
    verify(
      garrow_int16_array_builder_append_value(
        cast[ptr GArrowInt16ArrayBuilder](builder.handle), val
      )
    )
  elif T is uint16:
    verify(
      garrow_uint16_array_builder_append_value(
        cast[ptr GArrowUInt16ArrayBuilder](builder.handle), val
      )
    )
  elif T is int32:
    verify(
      garrow_int32_array_builder_append_value(
        cast[ptr GArrowInt32ArrayBuilder](builder.handle), val
      )
    )
  elif T is uint32:
    verify(
      garrow_uint32_array_builder_append_value(
        cast[ptr GArrowUInt32ArrayBuilder](builder.handle), val
      )
    )
  elif T is int64 or T is int:
    verify(
      garrow_int64_array_builder_append_value(
        cast[ptr GArrowInt64ArrayBuilder](builder.handle), val
      )
    )
  elif T is uint64:
    verify(
      garrow_uint64_array_builder_append_value(
        cast[ptr GArrowUInt64ArrayBuilder](builder.handle), val
      )
    )
  elif T is float32:
    verify(
      garrow_float_array_builder_append_value(
        cast[ptr GArrowFloatArrayBuilder](builder.handle), val
      )
    )
  elif T is float64:
    verify garrow_double_array_builder_append_value(
      cast[ptr GArrowDoubleArrayBuilder](builder.handle), val
    )
  elif T is string:
    # Pass the length: `append_value` runs strlen and stops at an embedded NUL.
    verify garrow_string_array_builder_append_string_len(
      cast[ptr GArrowStringArrayBuilder](builder.handle), val.cstring, val.len.gint32
    )
  elif T is seq[byte]:
    let gb = g_bytes_new(
      if val.len > 0:
        cast[pointer](val[0].unsafeAddr)
      else:
        nil,
      val.len.csize_t,
    )
    verify garrow_binary_array_builder_append_value_bytes(
      cast[ptr GArrowBinaryArrayBuilder](builder.handle), gb
    )
    g_bytes_unref(gb)

proc appendNull*[T](builder: ArrayBuilder[T]) =
  ## Append a null value to the builder.
  when T is bool:
    verify garrow_boolean_array_builder_append_null(
      cast[ptr GArrowBooleanArrayBuilder](builder.handle)
    )
  elif T is int8:
    verify garrow_int8_array_builder_append_null(
      cast[ptr GArrowInt8ArrayBuilder](builder.handle)
    )
  elif T is uint8:
    verify garrow_uint8_array_builder_append_null(
      cast[ptr GArrowUInt8ArrayBuilder](builder.handle)
    )
  elif T is int16:
    verify garrow_int16_array_builder_append_null(
      cast[ptr GArrowInt16ArrayBuilder](builder.handle)
    )
  elif T is uint16:
    verify garrow_uint16_array_builder_append_null(
      cast[ptr GArrowUInt16ArrayBuilder](builder.handle)
    )
  elif T is int32:
    verify garrow_int32_array_builder_append_null(
      cast[ptr GArrowInt32ArrayBuilder](builder.handle)
    )
  elif T is uint32:
    verify garrow_uint32_array_builder_append_null(
      cast[ptr GArrowUInt32ArrayBuilder](builder.handle)
    )
  elif T is int64:
    verify garrow_int64_array_builder_append_null(
      cast[ptr GArrowInt64ArrayBuilder](builder.handle)
    )
  elif T is uint64:
    verify garrow_uint64_array_builder_append_null(
      cast[ptr GArrowUInt64ArrayBuilder](builder.handle)
    )
  elif T is float32:
    verify garrow_float_array_builder_append_null(
      cast[ptr GArrowFloatArrayBuilder](builder.handle)
    )
  elif T is float64:
    verify garrow_double_array_builder_append_null(
      cast[ptr GArrowDoubleArrayBuilder](builder.handle)
    )
  elif T is seq[byte]:
    verify garrow_binary_array_builder_append_null(
      cast[ptr GArrowBinaryArrayBuilder](builder.handle)
    )
  else:
    verify garrow_array_builder_append_null(builder.handle)

proc append*[T](builder: ArrayBuilder[T], val: sink Option[T]) =
  if val.isSome():
    builder.append(val.get())
  else:
    builder.appendNull()

# ----------------------------------------------------------------------------
# Raw access helpers (zero-copy reads of an array's buffers)
# ----------------------------------------------------------------------------

proc rawValues*[T: ArrowNumeric](arr: Array[T]): ptr UncheckedArray[T] =
  ## Zero-copy pointer to the array's values, with the array offset already
  ## applied. The pointer is valid only while `arr` (or another reference to
  ## the same array) is alive. Null slots hold unspecified values: check
  ## `isValid` or `nullBitmap` before trusting them. May be nil when the
  ## array is empty.
  var length: gint64
  template get(fn: untyped, A: typedesc): untyped =
    cast[ptr UncheckedArray[T]](fn(cast[ptr A](arr.handle), addr length))

  when T is int8:
    get(garrow_int8_array_get_values, GArrowInt8Array)
  elif T is uint8:
    get(garrow_uint8_array_get_values, GArrowUInt8Array)
  elif T is int16:
    get(garrow_int16_array_get_values, GArrowInt16Array)
  elif T is uint16:
    get(garrow_uint16_array_get_values, GArrowUInt16Array)
  elif T is int32:
    get(garrow_int32_array_get_values, GArrowInt32Array)
  elif T is uint32:
    get(garrow_uint32_array_get_values, GArrowUInt32Array)
  elif T is int64 or T is int:
    get(garrow_int64_array_get_values, GArrowInt64Array)
  elif T is uint64:
    get(garrow_uint64_array_get_values, GArrowUInt64Array)
  elif T is float32:
    get(garrow_float_array_get_values, GArrowFloatArray)
  elif T is float64:
    get(garrow_double_array_get_values, GArrowDoubleArray)

template toOpenArray*(arr: Array): untyped =
  ## Zero-copy `openArray` view over a numeric array's values. Same lifetime
  ## and null rules as `rawValues`. `arr` is evaluated more than once, so
  ## pass a variable, not a call.
  toOpenArray(rawValues(arr), 0, garrow_array_get_length(arr.toPtr).int - 1)

func bitAt(bits: ptr UncheckedArray[uint8], i: int): bool {.inline.} =
  ((bits[i shr 3] shr (i and 7)) and 1) != 0

proc bufferBytes(handle: ptr GArrowBuffer): ptr UncheckedArray[uint8] =
  ## Data pointer of a buffer returned with transfer full; drops the wrapper.
  ## The bytes stay valid while the array that owns the buffer lives.
  if handle.isNil:
    return nil
  let gbytes = garrow_buffer_get_data(handle)
  var size: gsize
  result = cast[ptr UncheckedArray[uint8]](g_bytes_get_data(gbytes, addr size))
  g_bytes_unref(gbytes)
  g_object_unref(handle)

proc validityOf(arr: Array): seq[gboolean] =
  ## One gboolean per slot (1 = valid), read from the validity bitmap.
  ## Returns an empty seq when the array has no nulls.
  let n = garrow_array_get_length(arr.toPtr).int
  if n == 0 or garrow_array_get_n_nulls(arr.toPtr) == 0:
    return
  result = newSeq[gboolean](n) # all null until a bit says otherwise
  let bits = bufferBytes(garrow_array_get_null_bitmap(arr.toPtr))
  if bits.isNil:
    return
  let base = garrow_array_get_offset(arr.toPtr).int
  for i in 0 ..< n:
    if bitAt(bits, base + i):
      result[i] = 1

proc toIsValids(nullMask: openArray[bool]): seq[gboolean] =
  result = newSeq[gboolean](nullMask.len)
  for i, isNull in nullMask:
    if not isNull:
      result[i] = 1

type StringSlots = object
  ## Zero-copy view of a string array's offsets and character data.
  offsets: ptr UncheckedArray[int32]
  data: ptr UncheckedArray[char]
  base: int

proc stringSlots(arr: Array[string]): StringSlots =
  let bin = cast[ptr GArrowBinaryArray](arr.toPtr)
  result.offsets =
    cast[ptr UncheckedArray[int32]](bufferBytes(garrow_binary_array_get_offsets_buffer(bin)))
  result.data =
    cast[ptr UncheckedArray[char]](bufferBytes(garrow_binary_array_get_data_buffer(bin)))
  result.base = garrow_array_get_offset(arr.toPtr).int

proc slot(s: StringSlots, i: int): string {.inline.} =
  let a = s.offsets[s.base + i]
  let b = s.offsets[s.base + i + 1]
  result = newString(b - a)
  if b > a:
    copyMem(result[0].addr, s.data[a].addr, b - a)

# ----------------------------------------------------------------------------
# Bulk appends
# ----------------------------------------------------------------------------

proc appendRaw[T: ArrowNumeric](
    builder: ArrayBuilder[T], data: pointer, n: int, isValids: ptr gboolean
) =
  ## Bulk-appends `n` values from `data`. `isValids` is nil (all valid) or
  ## points at `n` gbooleans.
  let nValids = if isValids.isNil: 0'i64 else: n.gint64
  template bulk(fn: untyped, B, V: typedesc) =
    verify fn(cast[ptr B](builder.handle), cast[V](data), n.gint64, isValids, nValids)

  when T is int8:
    bulk(garrow_int8_array_builder_append_values, GArrowInt8ArrayBuilder, cstring)
  elif T is uint8:
    bulk(garrow_uint8_array_builder_append_values, GArrowUInt8ArrayBuilder, ptr guint8)
  elif T is int16:
    bulk(garrow_int16_array_builder_append_values, GArrowInt16ArrayBuilder, ptr gint16)
  elif T is uint16:
    bulk(
      garrow_uint16_array_builder_append_values, GArrowUInt16ArrayBuilder, ptr guint16
    )
  elif T is int32:
    bulk(garrow_int32_array_builder_append_values, GArrowInt32ArrayBuilder, ptr gint32)
  elif T is uint32:
    bulk(
      garrow_uint32_array_builder_append_values, GArrowUInt32ArrayBuilder, ptr guint32
    )
  elif T is int64 or T is int:
    bulk(garrow_int64_array_builder_append_values, GArrowInt64ArrayBuilder, ptr gint64)
  elif T is uint64:
    bulk(
      garrow_uint64_array_builder_append_values, GArrowUInt64ArrayBuilder, ptr guint64
    )
  elif T is float32:
    bulk(garrow_float_array_builder_append_values, GArrowFloatArrayBuilder, ptr gfloat)
  elif T is float64:
    bulk(garrow_double_array_builder_append_values, GArrowDoubleArrayBuilder, ptr gdouble)

proc appendBools(
    builder: ArrayBuilder[bool], values: openArray[bool], isValids: ptr gboolean
) =
  var bools = newSeq[gboolean](values.len)
  for i, v in values:
    if v:
      bools[i] = 1
  verify garrow_boolean_array_builder_append_values(
    cast[ptr GArrowBooleanArrayBuilder](builder.handle),
    bools[0].addr,
    values.len.gint64,
    isValids,
    (if isValids.isNil: 0'i64 else: values.len.gint64),
  )

proc c_memchr(s: pointer, c: cint, n: csize_t): pointer {.
  importc: "memchr", header: "<string.h>", noSideEffect
.}

proc appendStrings(
    builder: ArrayBuilder[string], values: openArray[string], isValids: ptr gboolean
) =
  # `append_strings` takes NUL-terminated strings. Use it unless a value has
  # an embedded NUL, which it would cut short.
  var hasNul = false
  for v in values:
    if v.len > 0 and not c_memchr(v[0].addr, 0, v.len.csize_t).isNil:
      hasNul = true
      break
  if not hasNul:
    var cstrs = newSeq[cstring](values.len)
    for i in 0 ..< values.len: # `for i, v` would copy each string
      cstrs[i] = values[i].cstring
    verify garrow_string_array_builder_append_strings(
      cast[ptr GArrowStringArrayBuilder](builder.handle),
      cstrs[0].addr,
      values.len.gint64,
      isValids,
      (if isValids.isNil: 0'i64 else: values.len.gint64),
    )
  else:
    let valid = cast[ptr UncheckedArray[gboolean]](isValids)
    for i in 0 ..< values.len:
      if not valid.isNil and valid[i] == 0:
        builder.appendNull()
      else:
        builder.append(values[i])

proc appendValues*[T](builder: ArrayBuilder[T], values: openArray[T]) =
  ## Append multiple values at once. Much faster than repeated `append` calls
  ## for numeric, bool and string builders.
  if len(values) == 0:
    return
  when T is ArrowNumeric:
    builder.appendRaw(values[0].addr, values.len, nil)
  elif T is bool:
    builder.appendBools(values, nil)
  elif T is string:
    builder.appendStrings(values, nil)
  else:
    for val in values:
      builder.append(val)

proc appendValues*[T](builder: ArrayBuilder[T], values: Array[T]) =
  ## Append every slot of `values`, keeping its nulls.
  let n = garrow_array_get_length(values.handle).int
  if n == 0:
    return
  let valid = validityOf(values)
  let validPtr: ptr gboolean = if valid.len > 0: valid[0].addr else: nil
  when T is ArrowNumeric:
    builder.appendRaw(values.rawValues, n, validPtr)
  elif T is bool:
    var length: gint64
    let data = garrow_boolean_array_get_values(
      cast[ptr GArrowBooleanArray](values.handle), addr length
    )
    try:
      verify garrow_boolean_array_builder_append_values(
        cast[ptr GArrowBooleanArrayBuilder](builder.handle),
        data,
        n.gint64,
        validPtr,
        (if validPtr.isNil: 0'i64 else: n.gint64),
      )
    finally:
      g_free(data)
  else:
    for i in 0 ..< n:
      if not validPtr.isNil and valid[i] == 0:
        builder.appendNull()
      else:
        builder.append(values[i])

proc finish*[T](builder: ArrayBuilder[T]): Array[T] =
  ## Build and return the finished `Array`. The builder is reset.
  let handle = verify garrow_array_builder_finish(builder.handle)
  result.handle = handle

# ============================================================================
# Array Operations
# ============================================================================

proc newArray*[T](values: sink seq[T]): Array[T] =
  ## Create an array from a Nim sequence.
  let builder = newArrayBuilder[T]()
  if len(values) != 0:
    builder.appendValues(values)
  result = builder.finish()

proc newArray*[T](values: sink seq[T], mask: openArray[bool]): Array[T] =
  ## Create an array with a validity mask. `true` in the mask marks a null.
  ## `mask` must be as long as `values`.
  if mask.len != values.len:
    raise newException(
      ValueError, fmt"mask has {mask.len} entries but there are {values.len} values"
    )
  let builder = newArrayBuilder[T]()
  if values.len > 0:
    when T is ArrowNumeric or T is bool or T is string:
      let valid = toIsValids(mask)
      when T is ArrowNumeric:
        builder.appendRaw(values[0].addr, values.len, valid[0].addr)
      elif T is bool:
        builder.appendBools(values, valid[0].addr)
      else:
        builder.appendStrings(values, valid[0].addr)
    else:
      for i in 0 ..< values.len:
        if mask[i]:
          builder.appendNull()
        else:
          builder.append(values[i])
  result = builder.finish()

proc newArray*[T](gptr: pointer): Array[T] =
  let gTp = newGType(T)
  let rawPtr = verify garrow_array_import(gptr, gTp.toPtr)
  result.handle = rawPtr

proc newArray*[T](handle: ptr GArrowArray): Array[T] =
  ## Wrap an existing C array handle.
  result.handle = handle

proc toTyped*[T: ArrowValue](arr: Array): Array[T] =
  ## Convert an untyped (or differently typed) Array to a typed Array.
  ## This is the key runtime -> compile-time bridge. The runtime GArrowType
  ## tag of the handle is checked against `T` before returning; a mismatch
  ## raises `TypeError`.
  if not isNil(arr.handle):
    arr.dataType.checkType(T)
    result.handle = cast[ptr GArrowArray](g_object_ref(arr.handle))

proc viewAs*[T: ArrowValue](arr: Array): Array[T] =
  ## Returns a zero-copy view of the array reinterpreted as type `T`.
  ## The underlying buffers are shared; only the type descriptor changes.
  let targetType = newGType(T)
  let handle = verify garrow_array_view(arr.handle, targetType.toPtr)
  result = toTyped[T](Array(handle: handle))

proc nullBitmap*(arr: Array): GBuffer =
  ## Returns the validity bitmap buffer of the array.
  let handle = garrow_array_get_null_bitmap(arr.handle)
  result = GBuffer(handle: handle)

proc valuesBuffer*(arr: Array): GBuffer =
  ## Returns the raw values data buffer of the array.
  ## Only valid for primitive arrays.
  let handle =
    garrow_primitive_array_get_data_buffer(cast[ptr GArrowPrimitiveArray](arr.handle))
  result = GBuffer(handle: handle)

proc `==`*[T, U](a: Array[T], b: Array[U]): bool =
  if a.handle == nil or b.handle == nil:
    return a.handle == b.handle
  garrow_array_equal(a.handle, b.handle).bool

# useful for testing or debugging
proc `==`*[T](a: Array[T], b: openArray[T]): bool =
  if a.len != b.len:
    return false

  var i = 0
  for v in a:
    if v != b[i]:
      return false
    inc i
  return true

proc len*(ar: Array): int =
  ## Returns the number of rows in the array.
  return garrow_array_get_length(ar.handle)

proc `[]`*[T](arr: Array[T], i: int): T =
  ## Returns the element at index `i`. Raises `IndexDefect` on out-of-bounds.
  ## For loops over many elements, `items`, `toOpenArray` and `toSeq` are
  ## much faster than calling `[]` repeatedly.
  let n = len(arr)
  if i < 0 or i >= n:
    raise newException(IndexDefect, fmt"index {i} not in 0 ..< {n}")

  when T is bool:
    let val =
      garrow_boolean_array_get_value(cast[ptr GArrowBooleanArray](arr.handle), i)
    return val != 0
  elif T is int8:
    return garrow_int8_array_get_value(cast[ptr GArrowInt8Array](arr.handle), i)
  elif T is uint8:
    return garrow_uint8_array_get_value(cast[ptr GArrowUInt8Array](arr.handle), i)
  elif T is int16:
    return garrow_int16_array_get_value(cast[ptr GArrowInt16Array](arr.handle), i)
  elif T is uint16:
    return garrow_uint16_array_get_value(cast[ptr GArrowUInt16Array](arr.handle), i)
  elif T is int32:
    return garrow_int32_array_get_value(cast[ptr GArrowInt32Array](arr.handle), i)
  elif T is uint32:
    return garrow_uint32_array_get_value(cast[ptr GArrowUInt32Array](arr.handle), i)
  elif T is int64 or T is int:
    return garrow_int64_array_get_value(cast[ptr GArrowInt64Array](arr.handle), i)
  elif T is uint64:
    return garrow_uint64_array_get_value(cast[ptr GArrowUInt64Array](arr.handle), i)
  elif T is float32:
    return garrow_float_array_get_value(cast[ptr GArrowFloatArray](arr.handle), i)
  elif T is float64:
    return garrow_double_array_get_value(cast[ptr GArrowDoubleArray](arr.handle), i)
  elif T is string:
    # get_value wraps the bytes without copying; this copies them once. It
    # also keeps embedded NULs, which get_string would cut off.
    let gb =
      garrow_binary_array_get_value(cast[ptr GArrowBinaryArray](arr.handle), i.gint64)
    var size: gsize
    let data = g_bytes_get_data(gb, addr size)
    result = newString(int(size))
    if size > 0:
      copyMem(addr result[0], data, int(size))
    g_bytes_unref(gb)
    return result
  elif T is seq[byte]:
    let gb =
      garrow_binary_array_get_value(cast[ptr GArrowBinaryArray](arr.handle), i.gint64)
    var size: gsize
    let data = g_bytes_get_data(gb, addr size)
    let sz = int(size)
    result = newSeq[byte](sz)
    if sz > 0:
      copyMem(addr result[0], data, sz)
    g_bytes_unref(gb)
    return result
  else:
    {.error: "Unsupported array type for indexing".}

proc `[]`*[T](arr: Array[T], slice: HSlice[int, int]): Array[T] =
  ## Returns a zero-copy slice covering `slice.a` to `slice.b`. The slice shares data with the base array.
  if slice.a < 0 or slice.b < 0:
    raise newException(IndexDefect, "Negative indexes are not supported")
  if slice.a > slice.b:
    raise newException(IndexDefect, fmt"Start: {slice.a} is greather than {slice.b}")
  if slice.b >= len(arr):
    raise newException(IndexDefect, fmt"index {slice.b} not in 0 ..< {len(arr)}")

  let offset = slice.a
  let length = slice.b - slice.a + 1
  result.handle = garrow_array_slice(arr.handle, offset.gint64, length.gint64)

iterator items*[T](arr: Array[T]): T =
  ## Iterates over all elements of the array. Numeric, bool and string arrays
  ## are read straight from their buffers; null slots yield whatever value
  ## the buffer holds there.
  let n = arr.len
  if n > 0:
    when T is ArrowNumeric:
      let p = arr.rawValues
      for i in 0 ..< n:
        yield p[i]
    elif T is bool:
      let bits = bufferBytes(
        garrow_primitive_array_get_data_buffer(cast[ptr GArrowPrimitiveArray](arr.handle))
      )
      let base = garrow_array_get_offset(arr.handle).int
      for i in 0 ..< n:
        yield bitAt(bits, base + i)
    elif T is string:
      let s = stringSlots(arr)
      for i in 0 ..< n:
        yield s.slot(i)
    else:
      for i in 0 ..< n:
        yield arr[i]

proc isNull*(arr: Array, i: int): bool =
  ## Returns whether the `i`-th value is null.
  if i < 0:
    raise newException(IndexDefect, "Negative indexes are not supported")
  if i >= len(arr):
    raise newException(IndexDefect, fmt"index {i} not in 0 ..< {len(arr)}")
  return garrow_array_is_null(arr.handle, i) != 0

proc isValid*(arr: Array, i: int): bool =
  ## Returns whether the `i`-th value is valid (not null).
  if i < 0:
    raise newException(IndexDefect, "Negative indexes are not supported")
  if i >= len(arr):
    raise newException(IndexDefect, fmt"index {i} not in 0 ..< {len(arr)}")
  return garrow_array_is_valid(arr.handle, i) != 0

proc nNulls*(arr: Array): int64 =
  ## Number of null values in the array
  result = garrow_array_get_n_nulls(arr.handle)

proc tryGet*[T](arr: Array[T], i: int): Option[T] =
  ## Returns `some(value)` if the `i`-th element is valid, `none` if null or out of bounds.
  if i < 0 or i >= arr.len:
    return none(T)
  if arr.isNull(i):
    return none(T)
  return some(arr[i])

proc toSeq*[T](arr: Array[T]): seq[T] =
  ## Copies the array into a new seq.
  let n = arr.len
  result = newSeq[T](n)
  if n == 0:
    return
  when T is ArrowNumeric:
    copyMem(addr result[0], arr.rawValues, n * sizeof(T))
  else:
    var i = 0
    for v in arr:
      result[i] = v
      inc i

proc `@`*[T](arr: Array[T]): seq[T] =
  arr.toSeq

proc `$`*(arr: Array): string =
  let cStr = verify garrow_array_to_string(arr.handle)
  result = $newGString(cStr, owned = true)

# ============================================================================
# ChunkedArray Types
# ============================================================================

type ChunkedArray*[T = Untyped] = object
  ## A columnar data structure composed of one or more `Array` chunks. Useful for data that doesn't fit in a single contiguous buffer.
  handle*: ptr GArrowChunkedArray

proc toPtr*[T](c: ChunkedArray[T] | ChunkedArray): ptr GArrowChunkedArray {.inline.} =
  c.handle

proc `=destroy`*[T](c: ChunkedArray[T]) =
  if not isNil(c.toPtr):
    g_object_unref(cast[gpointer](c.toPtr))

proc `=wasMoved`*[T](c: var ChunkedArray[T]) =
  c.handle = nil

proc `=dup`*[T](c: ChunkedArray[T]): ChunkedArray[T] =
  result.handle = c.handle
  if not isNil(c.handle):
    discard g_object_ref(c.handle)

proc `=copy`*[T](dest: var ChunkedArray[T], src: ChunkedArray[T]) =
  if dest.handle != src.handle:
    if not isNil(dest.handle):
      g_object_unref(dest.handle)
    dest.handle = src.handle
    if not isNil(src.handle):
      discard g_object_ref(dest.handle)

proc newChunkedArray*[T](chunks: openArray[Array[T]]): ChunkedArray[T] =
  ## Create a chunked array from one or more typed array chunks.
  let cList = newGList(chunks)
  var handle: ptr GArrowChunkedArray
  if len(cList) == 0:
    handle = verify garrow_chunked_array_new_empty(newGType(T).toPtr)
  else:
    handle = verify garrow_chunked_array_new(cList.list)
  result.handle = handle

proc newChunkedArray*[T](): ChunkedArray[T] {.inline.} =
  let dataType = newGType(T)
  let handle = verify garrow_chunked_array_new_empty(dataType.toPtr)
  result.handle = handle

proc newChunkedArray*[T](cAbiArrayStream: pointer): ChunkedArray[T] =
  let handle = verify garrow_chunked_array_import(cAbiArrayStream)
  result.handle = handle

proc newChunkedArray*[T](rawPtr: ptr GArrowChunkedArray): ChunkedArray[T] =
  result.handle = rawPtr

proc toTyped*[T: ArrowValue](ca: ChunkedArray): ChunkedArray[T] =
  ## Convert an untyped (or differently typed) ChunkedArray to a typed one.
  ## The runtime GArrowType tag is checked against `T` before returning; a
  ## mismatch raises `TypeError`.
  if not isNil(ca.handle):
    ca.getValueDataType.checkType(T)
    result.handle = cast[ptr GArrowChunkedArray](g_object_ref(ca.handle))

proc `==`*[T, U](a: ChunkedArray[T], b: ChunkedArray[U]): bool {.inline.} =
  ## Returns whether two chunked arrays are equal.
  result = garrow_chunked_array_equal(a.toPtr, b.toPtr) != 0

proc getValueDataType*(chunkedArray: ChunkedArray): GADType =
  result = newGType(garrow_chunked_array_get_value_data_type(chunkedArray.toPtr))

proc getValueType*(chunkedArray: ChunkedArray): GArrowType =
  result = garrow_chunked_array_get_value_type(chunkedArray.toPtr)

proc len*(chunkedArray: ChunkedArray): int =
  ## Returns the number of rows in the chunked array.
  result = int(garrow_chunked_array_get_length(chunkedArray.toPtr))

proc nRows*(chunkedArray: ChunkedArray): int64 {.inline.} =
  ## Number of rows in the chunked array
  result = garrow_chunked_array_get_n_rows(chunkedArray.toPtr).int64

proc nNulls*(chunkedArray: ChunkedArray): int64 {.inline.} =
  ## Number of null values in the chunked array
  result = garrow_chunked_array_get_n_nulls(chunkedArray.toPtr).int64

proc nChunks*(chunkedArray: ChunkedArray): uint =
  ## Returns the number of chunks in the chunked array.
  result = garrow_chunked_array_get_n_chunks(chunkedArray.toPtr)

proc getChunk*[T](chunkedArray: ChunkedArray[T], i: uint): Array[T] =
  ## Returns the chunk at index `i`. Raises `IndexDefect` on out-of-bounds.
  if i.int >= chunkedArray.len:
    raise newException(IndexDefect, "Chunk index out of bounds")
  let handle = garrow_chunked_array_get_chunk(chunkedArray.toPtr, i.guint)
  result.handle = handle

proc getChunks*[T](chunkedArray: ChunkedArray[T]): ptr GList =
  ## Returns a GList of all chunks. The caller must not free the list.
  result = garrow_chunked_array_get_chunks(chunkedArray.toPtr)

proc slice*(chunkedArray: ChunkedArray, offset: uint64, length: uint64): ChunkedArray =
  ## Returns a zero-copy slice of the chunked array starting at `offset` with the given `length`.
  if offset > chunkedArray.len.uint64:
    raise newException(IndexDefect, fmt"slice offset {offset} not in 0 .. {chunkedArray.len}")
  let handle =
    garrow_chunked_array_slice(chunkedArray.toPtr, offset.guint64, length.guint64)
  result = ChunkedArray(handle: handle)

proc slice*(chunkedArray: ChunkedArray, slice: HSlice[int, int]): ChunkedArray =
  if slice.a < 0 or slice.b < slice.a - 1:
    raise newException(IndexDefect, fmt"invalid slice {slice.a} .. {slice.b}")
  let start = uint64(slice.a)
  let length = uint64(slice.b - slice.a + 1)
  result = chunkedArray.slice(start, length)

proc `$`*(chunkedArray: ChunkedArray): string =
  let cStr = verify garrow_chunked_array_to_string(chunkedArray.toPtr)
  result = $newGString(cStr, owned = true)

proc combine*[T](chunkedArray: ChunkedArray[T]): Array[T] =
  ## Concatenate all chunks into a single contiguous `Array`.
  let handle = verify garrow_chunked_array_combine(chunkedArray.toPtr)
  result.handle = handle

proc exportCArray*(chunkedArray: ChunkedArray): pointer =
  result = verify garrow_chunked_array_export(chunkedArray.toPtr)

iterator chunks*[T](chunkedArray: ChunkedArray[T]): Array[T] =
  let nChunks = chunkedArray.nChunks()
  if len(chunkedArray) > 0:
    for i in 0.uint ..< nChunks:
      yield chunkedArray.getChunk(i)

# Random access into a chunked array needs the chunk that holds row `i`.
# Finding it by walking the chunks costs one GObject wrapper per chunk on
# every call, so the chunk handles and their start rows are computed once and
# attached to the GArrowChunkedArray as qdata. Every Nim wrapper of the same
# handle (copies, `toTyped`) shares the index, and GLib frees it with the
# object. The index lives in GLib memory and is freed with plain C calls, so
# it is safe whichever thread drops the last reference.

type ChunkIndex = object
  n: int
  starts: ptr UncheckedArray[int64] ## n + 1 entries; starts[n] is the length
  chunks: ptr UncheckedArray[ptr GArrowArray] ## owned references

let chunkIndexQuark = g_quark_from_static_string("narrow-chunk-index")

proc freeChunkIndex(p: gpointer) {.cdecl, gcsafe, raises: [].} =
  let idx = cast[ptr ChunkIndex](p)
  for k in 0 ..< idx.n:
    g_object_unref(idx.chunks[k])
  g_free(idx.starts)
  g_free(idx.chunks)
  g_free(p)

proc chunkIndex(handle: ptr GArrowChunkedArray): ptr ChunkIndex =
  let obj = cast[ptr GObject](handle)
  result = cast[ptr ChunkIndex](g_object_get_qdata(obj, chunkIndexQuark))
  if not result.isNil:
    return
  let n = garrow_chunked_array_get_n_chunks(handle).int
  let idx = cast[ptr ChunkIndex](g_malloc0(sizeof(ChunkIndex).gsize))
  idx.n = n
  idx.starts = cast[ptr UncheckedArray[int64]](g_malloc(((n + 1) * 8).gsize))
  idx.chunks =
    cast[ptr UncheckedArray[ptr GArrowArray]](g_malloc0((max(n, 1) * sizeof(pointer)).gsize))
  var total = 0'i64
  for k in 0 ..< n:
    let chunk = garrow_chunked_array_get_chunk(handle, k.guint)
    idx.chunks[k] = chunk
    idx.starts[k] = total
    total += garrow_array_get_length(chunk)
  idx.starts[n] = total
  # Another thread may have attached an index meanwhile; keep the first one.
  if g_object_replace_qdata(obj, chunkIndexQuark, nil, idx, freeChunkIndex, nil) != 0:
    result = idx
  else:
    freeChunkIndex(idx)
    result = cast[ptr ChunkIndex](g_object_get_qdata(obj, chunkIndexQuark))

proc locate(idx: ptr ChunkIndex, i: int): tuple[chunk: ptr GArrowArray, local: int] =
  ## Chunk holding row `i` (0 <= i < length) and the row inside it.
  var lo = 0
  var hi = idx.n - 1
  while lo < hi: # last chunk whose start is <= i; skips empty chunks
    let mid = (lo + hi + 1) shr 1
    if idx.starts[mid] <= i:
      lo = mid
    else:
      hi = mid - 1
  (idx.chunks[lo], i - idx.starts[lo].int)

proc locateChecked(chunkedArray: ChunkedArray, i: int): tuple[chunk: ptr GArrowArray, local: int] =
  let idx = chunkIndex(chunkedArray.toPtr)
  if i < 0 or i >= idx.starts[idx.n]:
    raise newException(IndexDefect, fmt"index {i} not in 0 ..< {idx.starts[idx.n]}")
  locate(idx, i)

proc `[]`*[T](chunkedArray: ChunkedArray[T], i: int): T =
  ## Element at row `i`. Finding the chunk is a binary search over an index
  ## built on first use.
  let (chunk, local) = chunkedArray.locateChecked(i)
  let arr = Array[T](handle: cast[ptr GArrowArray](g_object_ref(chunk)))
  result = arr[local]

proc isNull*(chunkedArray: ChunkedArray, i: int): bool =
  let (chunk, local) = chunkedArray.locateChecked(i)
  garrow_array_is_null(chunk, local.gint64) != 0

proc isValid*(chunkedArray: ChunkedArray, i: int): bool =
  result = not chunkedArray.isNull(i)

proc tryGet*[T](chunkedArray: ChunkedArray[T], i: int): Option[T] =
  if i < 0 or i >= chunkedArray.len:
    return none(T)
  if chunkedArray.isNull(i):
    return none(T)
  return some(chunkedArray[i])

proc `@`*[T](chunkedArray: ChunkedArray[T]): seq[T] =
  result = newSeq[T](chunkedArray.len)
  var idx = 0
  for chunk in chunkedArray.chunks:
    for item in chunk:
      result[idx] = item
      inc idx

iterator items*[T](chunkedArray: ChunkedArray[T]): lent T =
  if len(chunkedArray) > 0:
    for chunk in chunkedArray.chunks:
      for item in chunk:
        yield item

# ============================================================================
# Half-Float Array Types
# ============================================================================

arcGObject:
  type
    HGFloatArray* = object
      handle*: ptr GArrowHalfFloatArray

    HGFloatArrayBuilder* = object
      handle*: ptr GArrowHalfFloatArrayBuilder

    HGFloatScalar* = object
      handle*: ptr GArrowHalfFloatScalar

proc newHalfFloatArrayBuilder*(): HGFloatArrayBuilder =
  result.handle = garrow_half_float_array_builder_new()
  if isNil(result.handle):
    raise newException(OperationError, "Error creating half-float builder")

proc append*(builder: var HGFloatArrayBuilder, val: sink HalfFloat) =
  verify garrow_half_float_array_builder_append_value(builder.handle, val.uint16)

proc appendNull*(builder: var HGFloatArrayBuilder) =
  verify garrow_array_builder_append_null(cast[ptr GArrowArrayBuilder](builder.handle))

proc appendValues*(builder: var HGFloatArrayBuilder, values: openArray[HalfFloat]) =
  let len = values.len.gint64
  var vals = newSeq[uint16](values.len)
  for i, v in values:
    vals[i] = v.uint16
  verify garrow_half_float_array_builder_append_values(
    builder.handle, cast[ptr guint16](addr vals[0]), len, nil, 0
  )

proc finish*(builder: HGFloatArrayBuilder): HGFloatArray =
  let handle =
    verify garrow_array_builder_finish(cast[ptr GArrowArrayBuilder](builder.handle))
  result.handle = cast[ptr GArrowHalfFloatArray](handle)

proc newHalfFloatArray*(values: sink seq[HalfFloat]): HGFloatArray =
  var builder = newHalfFloatArrayBuilder()
  if values.len > 0:
    builder.appendValues(values)
  result = builder.finish()

proc newHalfFloatArray*(
    values: sink seq[HalfFloat], mask: openArray[bool]
): HGFloatArray =
  var builder = newHalfFloatArrayBuilder()
  for i in 0 ..< values.len:
    if i < mask.len and mask[i]:
      builder.appendNull()
    else:
      builder.append(values[i])
  result = builder.finish()

func len*(arr: HGFloatArray): int =
  garrow_array_get_length(cast[ptr GArrowArray](arr.handle)).int

func isNull*(arr: HGFloatArray, i: int): bool =
  if i < 0:
    raise newException(IndexDefect, "Negative indexes are not supported")
  if i >= arr.len:
    raise newException(IndexDefect, fmt"index {i} not in 0 ..< {arr.len}")
  garrow_array_is_null(cast[ptr GArrowArray](arr.handle), i.gint64) != 0

func `[]`*(arr: HGFloatArray, i: int): HalfFloat =
  if arr.len == 0:
    raise newException(IndexDefect, "Empty array")
  if i < 0:
    raise newException(IndexDefect, "Negative indexes are not supported")
  if i >= arr.len:
    raise newException(IndexDefect, fmt"index {i} not in 0 ..< {arr.len}")
  HalfFloat(garrow_half_float_array_get_value(arr.handle, i.gint64))

proc `$`*(arr: HGFloatArray): string =
  let cStr = verify garrow_array_to_string(cast[ptr GArrowArray](arr.handle))
  result = $newGString(cStr, owned = true)

proc toSeq*(arr: HGFloatArray): seq[HalfFloat] =
  result = newSeq[HalfFloat](arr.len)
  var length: gint64
  let data = garrow_half_float_array_get_values(arr.handle, addr length)
  let src = cast[ptr UncheckedArray[guint16]](data)
  for i in 0 ..< arr.len:
    result[i] = HalfFloat(src[i])

proc `@`*(arr: HGFloatArray): seq[HalfFloat] =
  arr.toSeq

iterator items*(arr: HGFloatArray): HalfFloat =
  for i in 0 ..< arr.len:
    yield arr[i]

proc newHalfFloatScalar*(value: HalfFloat): HGFloatScalar =
  result.handle = garrow_half_float_scalar_new(value.uint16)

func getValue*(scalar: HGFloatScalar): HalfFloat =
  HalfFloat(garrow_half_float_scalar_get_value(scalar.handle))

# ============================================================================
# Null Array Types
# ============================================================================

arcGObject:
  type
    NullArray* = object
      handle*: ptr GArrowNullArray

    NullArrayBuilder* = object
      handle*: ptr GArrowNullArrayBuilder

    NullScalar* = object
      handle*: ptr GArrowNullScalar

proc newNullArrayBuilder*(): NullArrayBuilder =
  result.handle = garrow_null_array_builder_new()
  if isNil(result.handle):
    raise newException(OperationError, "Error creating null array builder")

proc appendNull*(builder: var NullArrayBuilder) =
  verify garrow_null_array_builder_append_null(builder.handle)

proc appendNulls*(builder: var NullArrayBuilder, n: int) =
  verify garrow_null_array_builder_append_nulls(builder.handle, n.gint64)

proc finish*(builder: NullArrayBuilder): NullArray =
  let handle =
    verify garrow_array_builder_finish(cast[ptr GArrowArrayBuilder](builder.handle))
  result.handle = cast[ptr GArrowNullArray](handle)

proc newNullArray*(length: int): NullArray =
  result.handle = garrow_null_array_new(length.gint64)
  if isNil(result.handle):
    raise newException(OperationError, "Error creating null array")

proc newNullArray*(builder: NullArrayBuilder): NullArray =
  result = builder.finish()

func len*(arr: NullArray): int =
  garrow_array_get_length(cast[ptr GArrowArray](arr.handle)).int

func isNull*(arr: NullArray, i: int): bool =
  if i < 0:
    raise newException(IndexDefect, "Negative indexes are not supported")
  if i >= arr.len:
    raise newException(IndexDefect, fmt"index {i} not in 0 ..< {arr.len}")
  true

proc `$`*(arr: NullArray): string =
  let cStr = verify garrow_array_to_string(cast[ptr GArrowArray](arr.handle))
  result = $newGString(cStr, owned = true)

proc newNullScalar*(): NullScalar =
  result.handle = garrow_null_scalar_new()
