## Feather (Arrow IPC) file format reading and writing.
##
## Feather is the Arrow IPC file format on disk. Use `readFeather`/`writeFeather`
## or the `FeatherReader` type for direct access.
import ../core/[ffi, error]
import ../tabular/table
import ./filesystem

# ============================================================================
# Type Definitions
# ============================================================================

type
  FeatherReader* = object
    ## Reader for Feather file format.
    ## Wraps GArrowFeatherFileReader.
    handle: ptr GArrowFeatherFileReader
    stream: SeekableInputStream

  FeatherWriteProperties* = object
    ## Properties for writing Feather files (compression, etc.).
    ## Wraps GArrowFeatherWriteProperties.
    handle: ptr GArrowFeatherWriteProperties

# ============================================================================
# FeatherReader - ARC Hooks
# ============================================================================

proc `=destroy`*(reader: FeatherReader) =
  if not isNil(reader.handle):
    g_object_unref(reader.handle)
  `=destroy`(reader.stream)

proc `=wasMoved`*(reader: var FeatherReader) =
  reader.handle = nil
  `=wasMoved`(reader.stream)

proc `=dup`*(reader: FeatherReader): FeatherReader =
  result.handle = reader.handle
  result.stream = reader.stream
  if not isNil(reader.handle):
    discard g_object_ref(reader.handle)

proc `=copy`*(dest: var FeatherReader, src: FeatherReader) =
  if dest.handle != src.handle:
    if not isNil(dest.handle):
      g_object_unref(dest.handle)
    dest.handle = src.handle
    if not isNil(src.handle):
      discard g_object_ref(dest.handle)
  `=copy`(dest.stream, src.stream)

proc toPtr*(reader: FeatherReader): ptr GArrowFeatherFileReader {.inline.} =
  reader.handle

# ============================================================================
# FeatherWriteProperties - ARC Hooks
# ============================================================================

proc `=destroy`*(props: FeatherWriteProperties) =
  if not isNil(props.handle):
    g_object_unref(props.handle)

proc `=wasMoved`*(props: var FeatherWriteProperties) =
  props.handle = nil

proc `=dup`*(props: FeatherWriteProperties): FeatherWriteProperties =
  result.handle = props.handle
  if not isNil(props.handle):
    discard g_object_ref(props.handle)

proc `=copy`*(dest: var FeatherWriteProperties, src: FeatherWriteProperties) =
  if dest.handle != src.handle:
    if not isNil(dest.handle):
      g_object_unref(dest.handle)
    dest.handle = src.handle
    if not isNil(src.handle):
      discard g_object_ref(dest.handle)

proc toPtr*(
    props: FeatherWriteProperties
): ptr GArrowFeatherWriteProperties {.inline.} =
  props.handle

# ============================================================================
# FeatherReader - Constructors
# ============================================================================

proc newFeatherReader*(stream: SeekableInputStream): FeatherReader =
  ## Create a Feather file reader from a seekable input stream
  let handle = verify garrow_feather_file_reader_new(stream.handle)
  result.handle = handle
  result.stream = stream

proc newFeatherReader*(
    fs: FileSystem, path: string, memoryMap = true
): FeatherReader =
  ## Create a Feather file reader from a filesystem path. Local files are
  ## memory-mapped unless `memoryMap` is false; see `openReadable`.
  let stream = fs.openReadable(path, memoryMap)
  result = newFeatherReader(stream)

# ============================================================================
# FeatherReader - Methods
# ============================================================================

proc version*(reader: FeatherReader): int =
  ## Get the Feather format version
  int(garrow_feather_file_reader_get_version(reader.handle))

proc read*(reader: FeatherReader): ArrowTable =
  ## Read the entire table from the Feather file
  let handle = verify garrow_feather_file_reader_read(reader.handle)
  result = newArrowTable(handle)

proc readIndices*(reader: FeatherReader, indices: openArray[int]): ArrowTable =
  ## Read specific columns by their indices (0-based)
  ## This allows selective column reading for better performance
  if indices.len == 0:
    return reader.read()

  var cIndices = newSeq[gint](indices.len)
  for i, idx in indices:
    cIndices[i] = idx.gint

  let handle = verify garrow_feather_file_reader_read_indices(
    reader.handle, addr cIndices[0], indices.len.guint
  )
  result = newArrowTable(handle)

proc readNames*(reader: FeatherReader, names: openArray[string]): ArrowTable =
  ## Read specific columns by their names
  ## This allows selective column reading for better performance
  if names.len == 0:
    return reader.read()

  var cNames = newSeq[cstring](names.len)
  for i, name in names:
    cNames[i] = name.cstring

  let handle = verify garrow_feather_file_reader_read_names(
    reader.handle, addr cNames[0], names.len.guint
  )
  result = newArrowTable(handle)

# ============================================================================
# FeatherWriteProperties - Properties
# ============================================================================

# The GObject property is passed straight to Arrow C++'s Compression::type,
# where 6 is LZ4_FRAME while GArrowCompressionType calls 6 LZO and LZ4 is 5.
const FeatherLz4Frame = cint(6)

proc `compression=`*(
    props: FeatherWriteProperties, compression: GArrowCompressionType
) =
  ## Set the compression type for writing Feather files.
  ## Supports UNCOMPRESSED, LZ4 (stored as Arrow's LZ4_FRAME), and ZSTD.
  let value =
    if compression == GARROW_COMPRESSION_TYPE_LZ4:
      FeatherLz4Frame
    else:
      compression.cint
  g_object_set(props.handle, "compression", value, nil)

proc compression*(props: FeatherWriteProperties): GArrowCompressionType =
  ## Get the current compression type.
  var value: cint
  g_object_get(props.handle, "compression", addr value, nil)
  result =
    if value == FeatherLz4Frame:
      GARROW_COMPRESSION_TYPE_LZ4
    else:
      value.GArrowCompressionType

# ============================================================================
# FeatherWriteProperties - Constructors
# ============================================================================

proc newFeatherWriteProperties*(): FeatherWriteProperties =
  ## Create new write properties with default settings
  ## Default compression is LZ4 if available, otherwise uncompressed
  let handle = garrow_feather_write_properties_new()
  if handle.isNil:
    raise newException(IOError, "Failed to create FeatherWriteProperties")
  result.handle = handle

# ============================================================================
# High-level Convenience API
# ============================================================================

proc readFeatherFile*(uri: string): ArrowTable =
  ## Read an entire Feather file into a table
  let (fs, path) = resolveUri(uri)
  let reader = newFeatherReader(fs, path)
  result = reader.read()

proc readFeatherFile*(uri: string, columns: openArray[string]): ArrowTable =
  ## Read specific columns from a Feather file
  ## Raises KeyError if any column name does not exist
  let (fs, path) = resolveUri(uri)
  let reader = newFeatherReader(fs, path)
  result = reader.readNames(columns)

proc readFeatherFile*(uri: string, columnIndices: openArray[int]): ArrowTable =
  ## Read specific columns by index from a Feather file
  let (fs, path) = resolveUri(uri)
  let reader = newFeatherReader(fs, path)
  result = reader.readIndices(columnIndices)

proc writeFeatherFile*(uri: string, table: ArrowTable) =
  ## Write a table to a Feather file
  ## Uses default compression (LZ4 if available, otherwise uncompressed)
  let (fs, path) = resolveUri(uri)
  let stream = fs.openOutputStream(path)
  let props = newFeatherWriteProperties()
  verify garrow_table_write_as_feather(table.toPtr, stream.handle, props.handle)

proc writeFeatherFile*(uri: string, table: ArrowTable, props: FeatherWriteProperties) =
  ## Write a table to a Feather file with custom write properties
  let (fs, path) = resolveUri(uri)
  let stream = fs.openOutputStream(path)
  verify garrow_table_write_as_feather(table.toPtr, stream.handle, props.handle)
