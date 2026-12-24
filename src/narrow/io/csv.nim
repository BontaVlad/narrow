## CSV file reading and writing.
##
## Use `readCSV` to read a CSV file into an `ArrowTable` with automatic type
## inference, or `writeCsv` to write a table or record batch to CSV with Arrow's
## own CSV writer. `CsvReadOptions` and `WriteOptions` control parsing and
## formatting behavior.
import std/options
import ../core/[ffi, error]
import ../types/gtypes
import ../column/metadata
import ../tabular/[table, batch]
import ./filesystem

type
  CsvReadOptions* = object
    ## Options for CSV reading: delimiter, header row, column types, etc.
    handle*: ptr GArrowCSVReadOptions
    schema*: Option[Schema]

  CsvQuoting* = enum
    ## Which values the CSV writer puts in quotes.
    cqNeeded = GARROW_CSV_QUOTING_STYLE_NEEDED
      ## All string and binary values, and the header
    cqAllValid = GARROW_CSV_QUOTING_STYLE_ALL_VALID ## Everything except nulls
    cqNone = GARROW_CSV_QUOTING_STYLE_NONE
      ## Nothing except the header; a value that would need quotes raises
      ## `OperationError`

  WriteOptions* = object
    ## Options for CSV writing: header inclusion, batch size, delimiter, etc.
    includeHeader*: bool
    batchSize*: int
    delimiter*: char
    nullString*: string
    eol*: string
    quoting*: CsvQuoting

  Writable* = ArrowTable | RecordBatch

proc newCsvReadOptions*(
    allowNewlinesInValues: Option[bool] = none(bool),
    allowNullStrings: Option[bool] = none(bool),
    blockSize: Option[int] = none(int),
    checkUtf8: Option[bool] = none(bool),
    delimiter: Option[char] = none(char),
    escapeCharacter: Option[char] = none(char),
    generateColumnNames: Option[bool] = none(bool),
    ignoreEmptyLines: Option[bool] = none(bool),
    isDoubleQuoted: Option[bool] = none(bool),
    isEscaped: Option[bool] = none(bool),
    isQuoted: Option[bool] = none(bool),
    nSkipRows: Option[int] = none(int),
    quoteCharacter: Option[char] = none(char),
    useThreads: Option[bool] = none(bool),
): CsvReadOptions =
  ## Creates `CsvReadOptions` with optional property overrides.
  let handle = garrow_csv_read_options_new()
  if handle.isNil:
    raise newException(IOError, "Failed to create CsvReadOptions")
  result.handle = handle

  # Set optional properties
  if allowNewlinesInValues.isSome:
    g_object_set(
      result.handle,
      "allow-newlines-in-values",
      gboolean(allowNewlinesInValues.get),
      nil,
    )

  if allowNullStrings.isSome:
    g_object_set(
      result.handle, "allow-null-strings", gboolean(allowNullStrings.get), nil
    )

  if blockSize.isSome:
    g_object_set(result.handle, "block-size", gint(blockSize.get), nil)

  if checkUtf8.isSome:
    g_object_set(result.handle, "check-utf8", gboolean(checkUtf8.get), nil)

  if delimiter.isSome:
    g_object_set(result.handle, "delimiter", gchar(delimiter.get), nil)

  if escapeCharacter.isSome:
    g_object_set(result.handle, "escape-character", gchar(escapeCharacter.get), nil)

  if generateColumnNames.isSome:
    g_object_set(
      result.handle, "generate-column-names", gboolean(generateColumnNames.get), nil
    )

  if ignoreEmptyLines.isSome:
    g_object_set(
      result.handle, "ignore-empty-lines", gboolean(ignoreEmptyLines.get), nil
    )

  if isDoubleQuoted.isSome:
    g_object_set(result.handle, "is-double-quoted", gboolean(isDoubleQuoted.get), nil)

  if isEscaped.isSome:
    g_object_set(result.handle, "is-escaped", gboolean(isEscaped.get), nil)

  if isQuoted.isSome:
    g_object_set(result.handle, "is-quoted", gboolean(isQuoted.get), nil)

  if nSkipRows.isSome:
    g_object_set(result.handle, "n-skip-rows", gint(nSkipRows.get), nil)

  if quoteCharacter.isSome:
    g_object_set(result.handle, "quote-character", gchar(quoteCharacter.get), nil)

  if useThreads.isSome:
    g_object_set(result.handle, "use-threads", gboolean(useThreads.get), nil)

proc `=destroy`*(o: CsvReadOptions) =
  if o.handle != nil:
    g_object_unref(o.handle)
  # A generic field type only has the `var` form of the hook, and Nim 2.2 can't
  # tell that it never raises.
  {.cast(raises: []).}:
    `=destroy`(cast[ptr Option[Schema]](addr o.schema)[])

proc `=wasMoved`*(o: var CsvReadOptions) =
  o.handle = nil
  # Not an assignment: that would release the schema the new owner now holds.
  `=wasMoved`(o.schema)

proc `=dup`*(o: CsvReadOptions): CsvReadOptions =
  result.handle = o.handle
  result.schema = o.schema
  if o.handle != nil:
    discard g_object_ref(o.handle)

proc `=copy`*(dest: var CsvReadOptions, src: CsvReadOptions) =
  if dest.handle != src.handle:
    if dest.handle != nil:
      g_object_unref(dest.handle)
    dest.handle = src.handle
    if src.handle != nil:
      discard g_object_ref(dest.handle)
  dest.schema = src.schema

# Property getters
proc getAllowNewlinesInValues*(options: CsvReadOptions): bool =
  var value: gboolean
  g_object_get(options.handle, "allow-newlines-in-values", addr value, nil)
  result = value.bool

proc getAllowNullStrings*(options: CsvReadOptions): bool =
  var value: gboolean
  g_object_get(options.handle, "allow-null-strings", addr value, nil)
  result = value.bool

proc getBlockSize*(options: CsvReadOptions): int =
  var value: gint
  g_object_get(options.handle, "block-size", addr value, nil)
  result = value.int

proc getCheckUtf8*(options: CsvReadOptions): bool =
  var value: gboolean
  g_object_get(options.handle, "check-utf8", addr value, nil)
  result = value.bool

proc getDelimiter*(options: CsvReadOptions): char =
  var value: gchar
  g_object_get(options.handle, "delimiter", addr value, nil)
  result = value.char

proc getEscapeCharacter*(options: CsvReadOptions): char =
  var value: gchar
  g_object_get(options.handle, "escape-character", addr value, nil)
  result = value.char

proc getGenerateColumnNames*(options: CsvReadOptions): bool =
  var value: gboolean
  g_object_get(options.handle, "generate-column-names", addr value, nil)
  result = value.bool

proc getIgnoreEmptyLines*(options: CsvReadOptions): bool =
  var value: gboolean
  g_object_get(options.handle, "ignore-empty-lines", addr value, nil)
  result = value.bool

proc getIsDoubleQuoted*(options: CsvReadOptions): bool =
  var value: gboolean
  g_object_get(options.handle, "is-double-quoted", addr value, nil)
  result = value.bool

proc getIsEscaped*(options: CsvReadOptions): bool =
  var value: gboolean
  g_object_get(options.handle, "is-escaped", addr value, nil)
  result = value.bool

proc getIsQuoted*(options: CsvReadOptions): bool =
  var value: gboolean
  g_object_get(options.handle, "is-quoted", addr value, nil)
  result = value.bool

proc getNSkipRows*(options: CsvReadOptions): int =
  var value: gint
  g_object_get(options.handle, "n-skip-rows", addr value, nil)
  result = value.int

proc getQuoteCharacter*(options: CsvReadOptions): char =
  var value: gchar
  g_object_get(options.handle, "quote-character", addr value, nil)
  result = value.char

proc getUseThreads*(options: CsvReadOptions): bool =
  var value: gboolean
  g_object_get(options.handle, "use-threads", addr value, nil)
  result = value.bool

# Property setters
proc setAllowNewlinesInValues*(options: CsvReadOptions, value: bool) =
  g_object_set(options.handle, "allow-newlines-in-values", gboolean(value), nil)

proc setAllowNullStrings*(options: CsvReadOptions, value: bool) =
  g_object_set(options.handle, "allow-null-strings", gboolean(value), nil)

proc setBlockSize*(options: CsvReadOptions, value: int) =
  g_object_set(options.handle, "block-size", gint(value), nil)

proc setCheckUtf8*(options: CsvReadOptions, value: bool) =
  g_object_set(options.handle, "check-utf8", gboolean(value), nil)

proc setDelimiter*(options: CsvReadOptions, value: char) =
  g_object_set(options.handle, "delimiter", gchar(value), nil)

proc setEscapeCharacter*(options: CsvReadOptions, value: char) =
  g_object_set(options.handle, "escape-character", gchar(value), nil)

proc setGenerateColumnNames*(options: CsvReadOptions, value: bool) =
  g_object_set(options.handle, "generate-column-names", gboolean(value), nil)

proc setIgnoreEmptyLines*(options: CsvReadOptions, value: bool) =
  g_object_set(options.handle, "ignore-empty-lines", gboolean(value), nil)

proc setIsDoubleQuoted*(options: CsvReadOptions, value: bool) =
  g_object_set(options.handle, "is-double-quoted", gboolean(value), nil)

proc setIsEscaped*(options: CsvReadOptions, value: bool) =
  g_object_set(options.handle, "is-escaped", gboolean(value), nil)

proc setIsQuoted*(options: CsvReadOptions, value: bool) =
  g_object_set(options.handle, "is-quoted", gboolean(value), nil)

proc setNSkipRows*(options: CsvReadOptions, value: int) =
  g_object_set(options.handle, "n-skip-rows", gint(value), nil)

proc setQuoteCharacter*(options: CsvReadOptions, value: char) =
  g_object_set(options.handle, "quote-character", gchar(value), nil)

proc setUseThreads*(options: CsvReadOptions, value: bool) =
  g_object_set(options.handle, "use-threads", gboolean(value), nil)

# Column names methods
proc toCStrings(values: openArray[string]): seq[cstring] =
  ## Borrows the strings: `values` must outlive the result.
  result = newSeq[cstring](values.len)
  for i, value in values:
    result[i] = value.cstring

proc firstPtr(values: var seq[cstring]): ptr cstring =
  if values.len == 0:
    nil
  else:
    addr values[0]

proc addColumnName*(options: CsvReadOptions, name: string) =
  garrow_csv_read_options_add_column_name(options.handle, name.cstring)

proc setColumnNames*(options: CsvReadOptions, names: openArray[string]) =
  var cnames = names.toCStrings
  garrow_csv_read_options_set_column_names(
    options.handle, cnames.firstPtr, gsize(names.len)
  )

proc getColumnNames*(options: CsvReadOptions): seq[string] =
  let cnames = cast[ptr UncheckedArray[cstring]](garrow_csv_read_options_get_column_names(
    options.handle
  ))
  if cnames.isNil:
    return @[]
  defer:
    g_strfreev(cast[ptr cstring](cnames))

  var i = 0
  while not cnames[i].isNil:
    inc i
  result = newSeq[string](i)
  for j in 0 ..< i:
    result[j] = $cnames[j]

# Column types methods (requires DataType)
proc addColumnType*(options: CsvReadOptions, name: string, dataType: GADType) =
  garrow_csv_read_options_add_column_type(options.handle, name.cstring, dataType.handle)

proc addSchema*(options: var CsvReadOptions, schema: Schema) =
  garrow_csv_read_options_add_schema(options.handle, schema.handle)
  options.schema = some(schema)

proc addNullValue*(options: CsvReadOptions, value: string) =
  garrow_csv_read_options_add_null_value(options.handle, value.cstring)

proc setNullValues*(options: CsvReadOptions, values: openArray[string]) =
  var cvalues = values.toCStrings
  garrow_csv_read_options_set_null_values(
    options.handle, cvalues.firstPtr, gsize(values.len)
  )

proc addTrueValue*(options: CsvReadOptions, value: string) =
  garrow_csv_read_options_add_true_value(options.handle, value.cstring)

proc setTrueValues*(options: CsvReadOptions, values: openArray[string]) =
  var cvalues = values.toCStrings
  garrow_csv_read_options_set_true_values(
    options.handle, cvalues.firstPtr, gsize(values.len)
  )

proc addFalseValue*(options: CsvReadOptions, value: string) =
  garrow_csv_read_options_add_false_value(options.handle, value.cstring)

proc setFalseValues*(options: CsvReadOptions, values: openArray[string]) =
  var cvalues = values.toCStrings
  garrow_csv_read_options_set_false_values(
    options.handle, cvalues.firstPtr, gsize(values.len)
  )

proc selectColumns(tbl: ArrowTable, schema: Schema): ArrowTable =
  ## The columns named in `schema`, in its order.
  ## Raises `KeyError` if one is missing from the table.
  let tblSchema = tbl.schema
  var fields: seq[Field]
  var columns: seq[ptr GArrowChunkedArray]
  defer:
    for column in columns:
      g_object_unref(column)
  for field in schema.ffields:
    let idx = tblSchema.getFieldIndex(field.name)
    fields.add(tblSchema[idx])
    columns.add(garrow_table_get_column_data(tbl.toPtr, idx.gint))
  result = newArrowTableFromChunkedArrays(newSchema(fields), columns)

proc readCSV*(
    stream: InputStream | SeekableInputStream,
    options: CsvReadOptions = newCsvReadOptions(),
): ArrowTable =
  ## Reads CSV text from a stream, up to its end, into an `ArrowTable`.
  ##
  ## Use it with `openCompressedInputStream` to read a `.csv.gz` file.
  ##
  ## With `addSchema`, the table holds only the columns of the schema, in its
  ## order. Raises `KeyError` if the text does not have one of them.
  let reader = verify garrow_csv_reader_new(
    cast[ptr GArrowInputStream](stream.handle), options.handle
  )
  defer:
    g_object_unref(reader)
  result = newArrowTable(verify garrow_csv_reader_read(reader))

  if options.schema.isSome:
    result = result.selectColumns(options.schema.get)

proc readCSV*(uri: string, options: CsvReadOptions): ArrowTable =
  ## Reads a CSV file into an `ArrowTable` using the given options.
  ##
  ## With `addSchema`, the table holds only the columns of the schema, in its
  ## order. Raises `KeyError` if the file does not have one of them.
  let (fs, path) = resolveUri(uri)
  with fs.openInputStream(path), stream:
    result = readCSV(stream, options)

proc readCSV*(uri: string): ArrowTable =
  ## Reads a CSV file into an `ArrowTable` with default options.
  let options = newCsvReadOptions()
  return readCSV(uri, options)

proc newWriteOptions*(
    includeHeader = true,
    batchSize = 1024,
    delimiter = ',',
    nullString = "",
    eol = "\n",
    quoting = cqNeeded,
): WriteOptions =
  ## Creates `WriteOptions` with the given formatting parameters.
  ##
  ## `nullString` is written for nulls, never in quotes, so it stays different
  ## from a string value with the same text. A null in a table with one column
  ## gives an empty line, which `readCSV` skips by default: set a `nullString`,
  ## or read with `ignoreEmptyLines = some(false)`.
  WriteOptions(
    includeHeader: includeHeader,
    batchSize: batchSize,
    delimiter: delimiter,
    nullString: nullString,
    eol: eol,
    quoting: quoting,
  )

proc writeCsv*[T: Writable](writable: T, options: WriteOptions, output: OutputStream) =
  ## Writes a table or record batch to an output stream as CSV.
  ##
  ## Raises `OperationError` for types that have no text form, such as lists,
  ## and `ValueError` if `batchSize` is below one.
  if options.batchSize < 1:
    raise newException(ValueError, "batchSize must be at least 1")

  let csvOptions = garrow_csv_write_options_new()
  defer:
    g_object_unref(csvOptions)
  g_object_set(
    csvOptions,
    "include-header",
    gboolean(options.includeHeader),
    "batch-size",
    gint(options.batchSize),
    "delimiter",
    gint(options.delimiter),
    "null-string",
    options.nullString.cstring,
    "eol",
    options.eol.cstring,
    "quoting-style",
    gint(options.quoting.ord),
    nil,
  )

  let csvWriter =
    verify garrow_csv_writer_new(output.handle, writable.schema.toPtr, csvOptions)
  defer:
    g_object_unref(csvWriter)
  let writer = cast[ptr GArrowRecordBatchWriter](csvWriter)
  when T is ArrowTable:
    verify garrow_record_batch_writer_write_table(writer, writable.toPtr)
  else:
    verify garrow_record_batch_writer_write_record_batch(writer, writable.toPtr)
  verify garrow_record_batch_writer_close(writer)

proc writeCsv*[T: Writable](
    uri: string, writable: T, options: WriteOptions = newWriteOptions()
) =
  ## Writes a table or record batch to a CSV file at the given path or URI.
  let (fs, path) = resolveUri(uri)
  with fs.openOutputStream(path), stream:
    writeCsv(writable, options, stream)
