## Line-delimited JSON (JSONL / NDJSON) reading.
##
## Each line must be a JSON object representing one row. Column types are
## inferred from the JSON structure.
import std/options
import ../core/[ffi, error]
import ../column/metadata
import ../tabular/table
import ./filesystem

type
  JsonUnexpectedFieldBehavior* = enum
    Ignore = GARROW_JSON_READ_IGNORE
    Error = GARROW_JSON_READ_ERROR
    InferType = GARROW_JSON_READ_INFER_TYPE

  JsonReadOptions* = object ## Options for JSON reading.
    handle*: ptr GArrowJSONReadOptions
    schema: Option[Schema]

  JsonReader* = object ## Reader for line-delimited JSON files.
    handle*: ptr GArrowJSONReader

proc newJsonReadOptions*(
    unexpectedFieldBehavior: JsonUnexpectedFieldBehavior = Ignore,
    schema: Schema = Schema(),
): JsonReadOptions =
  ## Creates `JsonReadOptions` with an optional unexpected-field behavior and
  ## schema.
  let handle = garrow_json_read_options_new()
  if handle.isNil:
    raise newException(IOError, "Failed to create JsonReadOptions")
  result.handle = handle

  # Set the unexpected field behavior
  g_object_set(
    result.handle, "unexpected-field-behavior", gint(unexpectedFieldBehavior.ord), nil
  )

  if schema.handle != nil:
    g_object_set(result.handle, "schema", schema.handle, nil)
    result.schema = some(schema)

proc `=destroy`*(o: JsonReadOptions) =
  if o.handle != nil:
    g_object_unref(o.handle)
  # A generic field type only has the `var` form of the hook, and Nim 2.2 can't
  # tell that it never raises.
  {.cast(raises: []).}:
    `=destroy`(cast[ptr Option[Schema]](addr o.schema)[])

proc `=wasMoved`*(o: var JsonReadOptions) =
  o.handle = nil
  # Not an assignment: that would release the schema the new owner now holds.
  `=wasMoved`(o.schema)

proc `=dup`*(o: JsonReadOptions): JsonReadOptions =
  result.handle = o.handle
  result.schema = o.schema
  if o.handle != nil:
    discard g_object_ref(o.handle)

proc `=copy`*(dest: var JsonReadOptions, src: JsonReadOptions) =
  if dest.handle != src.handle:
    if dest.handle != nil:
      g_object_unref(dest.handle)
    dest.handle = src.handle
    if src.handle != nil:
      discard g_object_ref(dest.handle)
  dest.schema = src.schema

proc `schema=`*(options: var JsonReadOptions, schema: Schema) =
  ## Sets the schema used to read JSON, overriding type inference.
  g_object_set(options.handle, "schema", schema.handle, nil)
  options.schema = some(schema)

proc unexpectedFieldBehavior*(options: JsonReadOptions): JsonUnexpectedFieldBehavior =
  var value: gint
  g_object_get(options.handle, "unexpected-field-behavior", addr value, nil)
  result = JsonUnexpectedFieldBehavior(value)

proc `unexpectedFieldBehavior=`*(
    options: JsonReadOptions, value: JsonUnexpectedFieldBehavior
) =
  g_object_set(options.handle, "unexpected-field-behavior", gint(value.ord), nil)

proc `=destroy`*(r: JsonReader) =
  if r.handle != nil:
    g_object_unref(r.handle)

proc `=wasMoved`*(r: var JsonReader) =
  r.handle = nil

proc `=dup`*(r: JsonReader): JsonReader =
  result.handle = r.handle
  if r.handle != nil:
    discard g_object_ref(r.handle)

proc `=copy`*(dest: var JsonReader, src: JsonReader) =
  if dest.handle != src.handle:
    if dest.handle != nil:
      g_object_unref(dest.handle)
    dest.handle = src.handle
    if src.handle != nil:
      discard g_object_ref(dest.handle)

proc toPtr*(r: JsonReader): ptr GArrowJSONReader {.inline.} =
  r.handle

proc newJsonReader*(stream: InputStream, options: JsonReadOptions): JsonReader =
  ## Creates a JSON reader from an input stream and read options.
  let handle = verify garrow_json_reader_new(stream.handle, options.handle)
  result.handle = handle

proc read*(reader: JsonReader): ArrowTable =
  ## Reads all rows from the JSON reader into an `ArrowTable`.
  let tablePtr = verify garrow_json_reader_read(reader.handle)
  result = newArrowTable(tablePtr)

proc readJSON*(uri: string, options: JsonReadOptions): ArrowTable =
  ## Reads a line-delimited JSON file into an `ArrowTable` using the given options.
  let (fs, path) = resolveUri(uri)
  with fs.openInputStream(path), stream:
    let reader = newJsonReader(stream, options)
    result = reader.read()

proc readJSON*(uri: string): ArrowTable =
  ## Reads a line-delimited JSON file into an `ArrowTable` with default options.
  let options = newJsonReadOptions()
  return readJSON(uri, options)
