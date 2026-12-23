## Filesystem abstraction for local and remote storage.
##
## `LocalFileSystem` provides access to the local disk. `SubTreeFileSystem`
## sandboxes access to a subdirectory. All filesystems support input/output
## streams, file info, and directory listing.
from std/strutils import isAlphaAscii, startsWith
import ../core/[ffi, error, utils]
import ../types/[gtypes, glist]

const
  PropPath = "path"
  PropBaseName = "base-name"
  PropDirName = "dir-name"
  PropExtension = "extension"
  PropSize = "size"
  PropMtime = "mtime"
  PropFileType = "type"

# URI uses custom ref/unref functions
arcRef("g_uri_unref", "g_uri_ref"):
  type Uri* = object ## URI object for filesystem and resource identification
    handle*: ptr GUri

# Standard GObject types use arcGObject
arcGObject:
  type
    FileInfo* = object ## Information about a filesystem entry
      handle*: ptr GArrowFileInfo

    FileSelector* = object ## A selector for discovering files in a directory
      handle*: ptr GArrowFileSelector

    LocalFileSystemOptions* = object ## Options for creating a local filesystem
      handle*: ptr GArrowLocalFileSystemOptions

    InputStream* = object ## A readable stream
      handle*: ptr GArrowInputStream

    SeekableInputStream* = object
      ## A readable stream that supports random access (seeking)
      handle*: ptr GArrowSeekableInputStream

# Manual ARC — these don't use the macro
type OutputStream* = object ## A writable stream (manual: flush-on-destroy)
  handle*: ptr GArrowOutputStream

# TODO: not sure that I want inheritance here, we might go with distinct types and concepts
type
  FileSystemObj = object of RootObj
    ## Base filesystem object (manual: ref type with inheritance)
    handle*: ptr GArrowFileSystem

  FileSystem* = ref FileSystemObj

  LocalFileSystem* = ref object of FileSystemObj
    ## Filesystem implementation for local disk access.
    ## Provides access to files on the local machine. Symlinks are automatically
    ## followed except when deleting entries.

  SubTreeFileSystem* = ref object of FileSystemObj
    ## A filesystem rooted at a particular subdirectory.
    ## Useful for sandboxing filesystem access to a specific directory tree.
    basePath*: string

  SlowFileSystem* = ref object of FileSystemObj
    ## A filesystem wrapper that adds artificial latency (for testing)
    averageLatency*: float64

type StreamError* = object of CatchableError

# =============================================================================
# S3 Filesystem
# =============================================================================

arcGObject:
  type S3GlobalOptions* = object
    handle*: ptr GArrowS3GlobalOptions

proc newS3GlobalOptions*(): S3GlobalOptions =
  result.handle = garrow_s3_global_options_new()
  if result.handle.isNil:
    raise newException(OperationError, "Failed to create S3 global options")

func isS3Enabled*(): bool =
  garrow_s3_is_enabled() != 0

proc initializeS3*() =
  if not isS3Enabled().bool:
    let opts = newS3GlobalOptions()
    verify garrow_s3_initialize(opts.handle)

proc initializeS3*(options: S3GlobalOptions) =
  if not isS3Enabled().bool:
    verify garrow_s3_initialize(options.handle)

proc finalizeS3*() =
  if isS3Enabled().bool:
    verify garrow_s3_finalize()

arcGObject:
  type
    GcsFileSystem* = object
      handle*: ptr GArrowGCSFileSystem

    AzureFileSystem* = object
      handle*: ptr GArrowAzureFileSystem

    HdfsFileSystem* = object
      handle*: ptr GArrowHDFSFileSystem

# GCS / Azure / HDFS: Only `get_type` is available in the FFI surface.
# No constructors or options types are exposed. Instances may be
# obtained through Arrow Dataset's FileSystem discovery mechanism.

# =============================================================================
# Uri Implementation
# =============================================================================

proc newUri*(uriString: string): Uri =
  let flags = cast[GUriFlags](G_URI_FLAGS_NONE.uint or G_URI_FLAGS_HAS_PASSWORD.uint or
    G_URI_FLAGS_HAS_AUTH_PARAMS.uint)
  let parsedUri = g_uri_parse(uriString.cstring, flags, nil)
  if parsedUri != nil:
    result.handle = parsedUri
    return

  if uriString.len > 0 and uriString[0] == '/':
    let fileUri = "file://" & uriString
    result.handle = g_uri_parse(fileUri.cstring, flags, nil)
    if result.handle == nil:
      raise newException(OperationError, "Invalid URI: " & uriString)
  else:
    raise newException(OperationError, "Invalid URI: " & uriString)

proc newUri*(scheme, host, path: string, port: int = -1): Uri =
  let flags = cast[GUriFlags](G_URI_FLAGS_NONE.uint or G_URI_FLAGS_HAS_PASSWORD.uint or
    G_URI_FLAGS_HAS_AUTH_PARAMS.uint)
  let handle = g_uri_build(
    flags, scheme.cstring, nil, host.cstring, port.gint, path.cstring, nil, nil
  )
  if handle == nil:
    raise newException(OperationError, "Failed to build URI")
  result.handle = handle

proc isValidUri*(uriString: string): bool =
  g_uri_is_valid(uriString.cstring, G_URI_FLAGS_NONE, nil) != 0

proc getScheme*(uriString: string): string =
  let scheme = g_uri_parse_scheme(uriString.cstring)
  if scheme != nil:
    result = $scheme
    g_free(scheme)

proc isPlainPath(uri: string): bool =
  ## A path without a scheme. One letter is a Windows drive (`C:\data`), not a
  ## scheme.
  getScheme(uri).len <= 1

proc withoutDriveSlash(path: string): string =
  ## The path of `file:///C:/data` is `/C:/data`; Windows can't open the slash.
  when defined(windows):
    if path.len >= 3 and path[0] == '/' and path[1].isAlphaAscii and path[2] == ':':
      return path[1 .. ^1]
  path

proc scheme*(u: Uri): string =
  let s = g_uri_get_scheme(u.handle)
  if s != nil:
    result = $s

proc host*(u: Uri): string =
  let h = g_uri_get_host(u.handle)
  if h != nil:
    result = $h

proc port*(u: Uri): int =
  let p = g_uri_get_port(u.handle)
  if p < 0:
    result = -1
  else:
    result = p.int

proc path*(u: Uri): string =
  let p = g_uri_get_path(u.handle)
  if p != nil:
    result = $p

proc query*(u: Uri): string =
  let q = g_uri_get_query(u.handle)
  if q != nil:
    result = $q

proc fragment*(u: Uri): string =
  let f = g_uri_get_fragment(u.handle)
  if f != nil:
    result = $f

proc user*(u: Uri): string =
  let u = g_uri_get_user(u.handle)
  if u != nil:
    result = $u

proc password*(u: Uri): string =
  let p = g_uri_get_password(u.handle)
  if p != nil:
    result = $p

proc `$`*(u: Uri): string =
  let s = g_uri_to_string(u.handle)
  if s != nil:
    result = $s
    g_free(s)

proc toString*(u: Uri): string =
  $u

template with*(resource, name, body: untyped): untyped =
  block:
    var name = resource
    defer:
      name.close()
    body

# =============================================================================
# LocalFileSystemOptions Implementation
# =============================================================================

proc newLocalFileSystemOptions*(): LocalFileSystemOptions =
  var handle = garrow_local_file_system_options_new()

  result.handle = handle

# =============================================================================
# FileInfo Implementation
# =============================================================================

proc newFileInfo*(): FileInfo =
  var handle = garrow_file_info_new()

  result.handle = handle

proc isValid*(info: FileInfo): bool {.inline.} =
  ## Check if the FileInfo handle is valid
  info.handle != nil

proc `==`*(a, b: FileInfo): bool =
  ## Compare two FileInfo objects for equality
  if not a.isValid or not b.isValid:
    return false
  return garrow_file_info_equal(a.handle, b.handle) != 0

proc isDir*(info: FileInfo): bool =
  garrow_file_info_is_dir(info.handle).bool

proc isFile*(info: FileInfo): bool =
  garrow_file_info_is_file(info.handle).bool

proc fileType*(info: FileInfo): GArrowFileType =
  var fileType: cint = 0
  g_object_get(info.handle, PropFileType.cstring, addr fileType, nil)
  result = GArrowFileType(fileType)

proc path*(info: FileInfo): string =
  var gstr = newGString(nil)
  g_object_get(info.handle, PropPath.cstring, addr gstr.handle, nil)
  if gstr.handle != nil:
    result = $move(gstr)

proc baseName*(info: FileInfo): string =
  var gstr = newGString(nil)
  g_object_get(info.handle, PropBaseName.cstring, addr gstr.handle, nil)
  if gstr.handle != nil:
    result = $move(gstr)

proc dirName*(info: FileInfo): string =
  var gstr = newGString(nil)
  g_object_get(info.handle, PropDirName.cstring, addr gstr.handle, nil)
  if gstr.handle != nil:
    result = $move(gstr)

proc extension*(info: FileInfo): string =
  var gstr = newGString(nil)
  g_object_get(info.handle, PropExtension.cstring, addr gstr.handle, nil)
  if gstr.handle != nil:
    result = $move(gstr)

proc size*(info: FileInfo): int64 =
  var size: int64 = -1
  g_object_get(info.handle, PropSize.cstring, addr size, nil)
  result = size

proc mtime*(info: FileInfo): int64 =
  var mtime: int64 = 0
  g_object_get(info.handle, PropMtime.cstring, addr mtime, nil)
  result = mtime

proc exists*(info: FileInfo): bool =
  ## Check if the entry exists
  info.fileType != GARROW_FILE_TYPE_NOT_FOUND and
    info.fileType != GARROW_FILE_TYPE_UNKNOWN

proc `$`*(info: FileInfo): string =
  ## Get a string representation of the FileInfo
  let cstr = garrow_file_info_to_string(info.handle)
  result = $newGString(cstr, owned = true)

# =============================================================================
# FileSelector Implementation
# =============================================================================

proc newFileSelector*(
    baseDir: string,
    recursive: bool = false,
    allowNotFound: bool = false,
    maxRecursion: int32 = 100,
): FileSelector =
  ## Create a new file selector for discovering files in a directory
  ##
  ## Parameters:
  ## - `baseDir`: The directory to search in
  ## - `recursive`: Whether to search subdirectories recursively
  ## - `allowNotFound`: If true, don't error when baseDir doesn't exist
  ## - `maxRecursion`: Maximum depth for recursive search
  ##
  ## Example:
  ## ```nim
  ## let selector = newFileSelector("/data", recursive = true)
  ## for info in fs.getFileInfos(selector):
  ##   echo info.path
  ## ```
  let handle = g_object_new(
    garrow_file_selector_get_type(),
    "base-dir",
    baseDir.cstring,
    "recursive",
    recursive.cint,
    "allow-not-found",
    allowNotFound.cint,
    "max-recursion",
    maxRecursion,
    nil,
  )

  result.handle = cast[ptr GArrowFileSelector](handle)

proc baseDir*(sel: FileSelector): string =
  ## Get the base directory of the selector
  var dir: cstring
  g_object_get(sel.handle, "base-dir", addr dir, nil)
  result = $dir
  g_free(dir)

proc recursive*(sel: FileSelector): bool =
  ## Get whether the selector is recursive
  var rec: cint
  g_object_get(sel.handle, "recursive", addr rec, nil)
  result = rec != 0

proc allowNotFound*(sel: FileSelector): bool =
  ## Get whether the selector allows not found
  var allow: cint
  g_object_get(sel.handle, "allow-not-found", addr allow, nil)
  result = allow != 0

proc maxRecursion*(sel: FileSelector): int32 =
  ## Get the maximum recursion depth
  var maxRec: cint
  g_object_get(sel.handle, "max-recursion", addr maxRec, nil)
  result = maxRec

# =============================================================================
# Helper: Convert GBytes to seq[byte]
# =============================================================================

proc toBytesSeq(gbytes: ptr GBytes): seq[byte] =
  ## Convert GBytes to Nim seq[byte] and free the GBytes
  if gbytes == nil:
    return @[]

  let size = g_bytes_get_size(gbytes)
  if size == 0:
    g_bytes_unref(gbytes)
    return @[]

  var sizeOut: gsize
  let data = g_bytes_get_data(gbytes, addr sizeOut)

  result = newSeq[byte](Natural(sizeOut))
  if sizeOut > 0:
    copyMem(addr result[0], data, Natural(sizeOut))

  g_bytes_unref(gbytes)

proc toBytesSeq(buffer: ptr GArrowBuffer): seq[byte] =
  ## Convert GArrowBuffer to Nim seq[byte] and unref the buffer
  if buffer == nil:
    return @[]

  let gbytes = garrow_buffer_get_data(buffer)
  result = toBytesSeq(gbytes)
  g_object_unref(buffer)

# =============================================================================
# Stream Implementations
# =============================================================================

# TODO: maybe converters? this is more explicit
proc asWritable(stream: OutputStream): ptr GArrowWritable {.inline.} =
  cast[ptr GArrowWritable](stream.handle)

proc asReadable(stream: InputStream): ptr GArrowReadable {.inline.} =
  cast[ptr GArrowReadable](stream.handle)

proc asReadable(stream: SeekableInputStream): ptr GArrowReadable {.inline.} =
  ## Cast to GArrowReadable interface
  cast[ptr GArrowReadable](stream.handle)

proc toPtr*(stream: OutputStream): ptr GArrowOutputStream {.inline.} =
  stream.handle

# =============================================================================
# InputStream Implementation
# =============================================================================

proc isValid*(stream: InputStream): bool {.inline.} =
  stream.handle != nil

proc close*(stream: InputStream) =
  ## Close the input stream (releases the underlying resource)
  discard
  # if stream.handle != nil:
  #   g_object_unref(stream.handle)

proc read*(stream: InputStream, nBytes: int64): seq[byte] =
  ## Read up to nBytes from the stream
  ## 
  ## Returns the bytes read. May return fewer bytes than requested
  ## if end of stream is reached.
  if stream.handle == nil:
    raise newException(StreamError, "Cannot read from closed stream")

  let gbytes = verify garrow_readable_read_bytes(stream.asReadable, nBytes.gint64)
  result = toBytesSeq(gbytes)

proc readBuffer*(stream: InputStream, nBytes: int64): seq[byte] =
  ## Read using GArrowBuffer (alternative implementation)
  if stream.handle == nil:
    raise newException(StreamError, "Cannot read from closed stream")

  let buffer = verify garrow_readable_read(stream.asReadable, nBytes.gint64)
  result = toBytesSeq(buffer)

proc readAll*(stream: InputStream, chunkSize: int64 = 65536): seq[byte] =
  ## Read all remaining data from the stream
  result = @[]
  while true:
    let chunk = stream.read(chunkSize)
    if chunk.len == 0:
      break
    result.add(chunk)

proc readString*(stream: InputStream, nBytes: int64): string =
  ## Read nBytes as a string (avoids intermediate seq[byte] allocation).
  let gbytes = verify garrow_readable_read_bytes(stream.asReadable, nBytes.gint64)
  if gbytes == nil:
    return ""

  let size = g_bytes_get_size(gbytes)
  if size == 0:
    g_bytes_unref(gbytes)
    return ""

  var sizeOut: gsize
  let data = g_bytes_get_data(gbytes, addr sizeOut)

  result = newString(sizeOut.int)
  if sizeOut > 0:
    copyMem(addr result[0], data, Natural(sizeOut))

  g_bytes_unref(gbytes)

proc readAllString*(stream: InputStream): string =
  ## Read all remaining data as a string.
  let data = stream.readAll()
  result = newString(data.len)
  if data.len > 0:
    copyMem(addr result[0], unsafeAddr data[0], data.len)

# =============================================================================
# SeekableInputStream Implementation
# =============================================================================

proc isValid*(stream: SeekableInputStream): bool {.inline.} =
  stream.handle != nil

proc close*(stream: SeekableInputStream) =
  ## Close the seekable input stream
  discard
  # if stream.handle != nil:
  #   g_object_unref(stream.handle)

proc size*(stream: SeekableInputStream): uint64 =
  ## Get the total size of the stream in bytes
  if stream.handle == nil:
    raise newException(StreamError, "Cannot get size of closed stream")
  verify garrow_seekable_input_stream_get_size(stream.handle)

proc read*(stream: SeekableInputStream, nBytes: int64): seq[byte] =
  ## Read up to nBytes from current position
  if stream.handle == nil:
    raise newException(StreamError, "Cannot read from closed stream")

  let gbytes = verify garrow_readable_read_bytes(stream.asReadable, nBytes.gint64)
  result = toBytesSeq(gbytes)

proc readAt*(stream: SeekableInputStream, position: int64, nBytes: int64): seq[byte] =
  ## Read nBytes starting at position (random access)
  ## 
  ## Does not change the stream's current position for sequential reads.
  if stream.handle == nil:
    raise newException(StreamError, "Cannot read from closed stream")

  let gbytes = verify garrow_seekable_input_stream_read_at_bytes(
    stream.handle, position.gint64, nBytes.gint64
  )
  result = toBytesSeq(gbytes)

proc readAtBuffer*(
    stream: SeekableInputStream, position: int64, nBytes: int64
): seq[byte] =
  ## Read using GArrowBuffer (alternative)
  if stream.handle == nil:
    raise newException(StreamError, "Cannot read from closed stream")

  let buffer = verify garrow_seekable_input_stream_read_at(
    stream.handle, position.gint64, nBytes.gint64
  )
  result = toBytesSeq(buffer)

proc readAll*(stream: SeekableInputStream): seq[byte] =
  ## Read entire stream contents
  let totalSize = stream.size
  if totalSize == 0:
    return @[]
  stream.readAt(0, totalSize.int64)

proc readString*(stream: SeekableInputStream, nBytes: int64): string =
  ## Read nBytes as a string
  let data = stream.read(nBytes)
  result = newString(data.len)
  if data.len > 0:
    copyMem(addr result[0], unsafeAddr data[0], data.len)

proc readAtString*(
    stream: SeekableInputStream, position: int64, nBytes: int64
): string =
  ## Read nBytes at position as a string
  let data = stream.readAt(position, nBytes)
  result = newString(data.len)
  if data.len > 0:
    copyMem(addr result[0], unsafeAddr data[0], data.len)

proc readAllString*(stream: SeekableInputStream): string =
  ## Read entire stream as a string
  let data = stream.readAll()
  result = newString(data.len)
  if data.len > 0:
    copyMem(addr result[0], unsafeAddr data[0], data.len)

# =============================================================================
# OutputStream Implementation
# =============================================================================

proc `=destroy`*(stream: OutputStream) =
  if stream.handle != nil:
    # Flush before destroying
    var error: ptr GError = nil
    discard garrow_writable_flush(stream.asWritable, addr error)
    if error != nil:
      g_error_free(error)

    g_object_unref(stream.handle)

proc `=sink`*(dest: var OutputStream, src: OutputStream) =
  if dest.handle != nil and dest.handle != src.handle:
    # Flush before releasing
    var error: ptr GError = nil
    discard garrow_writable_flush(dest.asWritable, addr error)
    if error != nil:
      g_error_free(error)
    g_object_unref(dest.handle)
  dest.handle = src.handle

proc `=copy`*(dest: var OutputStream, src: OutputStream) =
  if dest.handle != src.handle:
    if dest.handle != nil:
      # Flush before releasing
      var error: ptr GError = nil
      discard garrow_writable_flush(dest.asWritable, addr error)
      if error != nil:
        g_error_free(error)
      g_object_unref(dest.handle)
    dest.handle = src.handle
    if src.handle != nil:
      discard g_object_ref(dest.handle)

proc `=wasMoved`*(stream: var OutputStream) =
  stream.handle = nil

proc isValid*(stream: OutputStream): bool {.inline.} =
  stream.handle != nil

proc flush*(stream: OutputStream) =
  ## Flush any buffered data to the underlying storage
  if stream.handle == nil:
    raise newException(StreamError, "Cannot flush closed stream")
  verify garrow_writable_flush(stream.asWritable)

proc isClosed*(stream: OutputStream): bool =
  ## Returns true once the stream was closed, or if it has no handle.
  stream.handle == nil or garrow_file_is_closed(cast[ptr GArrowFile](stream.handle)) != 0

proc close*(stream: OutputStream) =
  ## Writes out everything that is still buffered and closes the stream.
  ## Closing a stream again does nothing.
  if not stream.isClosed:
    verify garrow_file_close(cast[ptr GArrowFile](stream.handle))

proc write*(stream: OutputStream, data: openArray[byte]) =
  ## Write bytes to the stream
  if stream.isClosed:
    raise newException(StreamError, "Cannot write to closed stream")

  if data.len == 0:
    return

  verify garrow_writable_write(
    stream.asWritable, cast[ptr guint8](unsafeAddr data[0]), data.len.gint64
  )

proc write*(stream: OutputStream, data: string) =
  ## Write a string to the stream
  if stream.isClosed:
    raise newException(StreamError, "Cannot write to closed stream")

  if data.len == 0:
    return

  verify garrow_writable_write(
    stream.asWritable, cast[ptr guint8](unsafeAddr data[0]), data.len.gint64
  )

proc writeLine*(stream: OutputStream, data: string) =
  ## Write a string followed by a newline
  stream.write(data)
  stream.write("\n")

proc tell*(stream: OutputStream): int64 =
  ## Get the current stream position (bytes written so far)
  if stream.handle == nil:
    raise newException(StreamError, "Cannot tell position of closed stream")
  result = verify garrow_file_tell(cast[ptr GArrowFile](stream.handle))

# =============================================================================
# FileSystem Implementation
# =============================================================================

proc `=destroy`*(fs: FileSystemObj) =
  if fs.handle != nil:
    g_object_unref(fs.handle)

proc isValid*(fs: FileSystem): bool {.inline.} =
  ## Check if the filesystem handle is valid
  fs != nil and fs.handle != nil

proc newFileSystem*(p: ptr GArrowFileSystem): FileSystem =
  ## Wraps an existing `GArrowFileSystem` pointer.
  new(result)
  result.handle = p

proc newFileSystem*(uri: string): FileSystem =
  ## Create a filesystem from a URI string
  ##
  ## The URI scheme determines the filesystem type:
  ## - `file://` or no scheme: Local filesystem
  ## - `s3://`: Amazon S3 (requires S3 initialization)
  ##
  ## Example:
  ## ```nim
  ## let localFs = newFileSystem("file:///home/user")
  ## let s3Fs = newFileSystem("s3://my-bucket/prefix")
  ## ```
  new(result)
  let uriString =
    if uri.isPlainPath:
      # The local file system has no root of its own, and a plain path need not
      # be a valid URI: it can be relative or contain spaces.
      "file:///"
    else:
      uri
  let handle = verify garrow_file_system_create(uriString.cstring)
  result.handle = handle

proc newFileSystem*(uri: Uri): FileSystem =
  ## Create a filesystem from a Uri object
  ##
  ## Example:
  ## ```nim
  ## let uri = newUri("file:///home/user")
  ## let localFs = newFileSystem(uri)
  ## ```
  let uriString = $uri
  new(result)
  let handle = verify garrow_file_system_create(uriString.cstring)
  result.handle = handle

proc pathInFileSystem(uri: Uri): string =
  ## Object stores address a file as `bucket/key`, all others by the path alone.
  if uri.scheme in ["s3", "gs", "gcs"]:
    uri.host & uri.path
  else:
    uri.path.withoutDriveSlash

proc resolveUri*(uri: string): tuple[fs: FileSystem, path: string] =
  ## Splits a URI into its file system and the path to open on it. Text without
  ## a scheme is a local path and is used as it is, so it can be relative or
  ## contain spaces, `#` and `%`; in a URI those have to be percent-encoded.
  ## On Windows, write `C:\data\a.csv` or `file:///C:/data/a.csv`.
  let path =
    if uri.isPlainPath:
      uri
    else:
      newUri(uri).pathInFileSystem
  result = (newFileSystem(uri), path)

proc typeName*(fs: FileSystem): string =
  ## Get the filesystem type name (e.g., "local", "s3", "gcs")
  let cstr = garrow_file_system_get_type_name(fs.handle)
  if cstr != nil:
    result = $newGString(cstr, owned = true)

proc getFileInfo*(fs: FileSystem, path: string): FileInfo =
  ## Get information about a single path
  ##
  ## Returns FileInfo even if the path doesn't exist (with type = ftNotFound)
  result.handle = verify garrow_file_system_get_file_info(fs.handle, path.cstring)

proc getFileInfos*(fs: FileSystem, paths: openArray[string]): seq[FileInfo] =
  ## Get information about multiple paths
  ##
  ## More efficient than calling getFileInfo multiple times.
  if paths.len == 0:
    return @[]

  # Convert paths to C strings array
  var cPaths = newSeq[cstring](paths.len)
  for i, p in paths:
    cPaths[i] = p.cstring

  let glistPtr = verify garrow_file_system_get_file_infos_paths(
    fs.handle, addr cPaths[0], paths.len.gsize
  )

  let gList = newGlist[ptr GArrowFileInfo](glistPtr, owned = false)
  result = newSeqOfCap[FileInfo](gList.len)
  for p in gList:
    let handle = cast[ptr GArrowFileInfo](p)
    if not isNil(handle):
      discard g_object_ref(handle)
    result.add(FileInfo(handle: handle))
  g_list_free_full(glistPtr, cast[GDestroyNotify](g_object_unref))

proc getFileInfos*(fs: FileSystem, selector: FileSelector): seq[FileInfo] =
  ## Get information about files matching a selector
  let glistPtr =
    verify garrow_file_system_get_file_infos_selector(fs.handle, selector.handle)
  let gList = newGlist[ptr GArrowFileInfo](glistPtr)
  result = newSeqOfCap[FileInfo](gList.len)

  for p in gList:
    let handle = cast[ptr GArrowFileInfo](p)
    result.add(FileInfo(handle: handle))

proc createDir*(fs: FileSystem, path: string, recursive = true) =
  ## Create a directory
  ##
  ## Parameters:
  ## - `path`: Path to the directory to create
  ## - `recursive`: If true, create parent directories as needed
  verify garrow_file_system_create_dir(fs.handle, path.cstring, recursive.gboolean)

proc deleteDir*(fs: FileSystem, path: string) =
  ## Delete a directory and all its contents
  ##
  ## Fails if the path is not a directory.
  verify garrow_file_system_delete_dir(fs.handle, path.cstring)

proc deleteDirContents*(fs: FileSystem, path: string) =
  ## Delete the contents of a directory, but not the directory itself
  verify garrow_file_system_delete_dir_contents(fs.handle, path.cstring)

proc deleteFile*(fs: FileSystem, path: string) =
  ## Delete a file
  ##
  ## Fails if the path is not a regular file.
  verify garrow_file_system_delete_file(fs.handle, path.cstring)

proc deleteFiles*(fs: FileSystem, paths: openArray[string]) =
  ## Delete multiple files
  ##
  ## More efficient than calling deleteFile multiple times.
  ## All paths must be regular files.
  if paths.len == 0:
    return

  var cPaths = newSeq[cstring](paths.len)
  for i, p in paths:
    cPaths[i] = p.cstring

  verify garrow_file_system_delete_files(fs.handle, addr cPaths[0], paths.len.gsize)

proc move*(fs: FileSystem, src, dest: string) =
  ## Move/rename a file or directory
  ##
  ## If `dest` already exists and is a directory, and `src` is also a directory,
  ## `src` is moved into `dest`.
  verify garrow_file_system_move(fs.handle, src.cstring, dest.cstring)

proc rename*(fs: FileSystem, src, dest: string) {.inline.} =
  ## Alias for move
  fs.move(src, dest)

proc copyFile*(fs: FileSystem, src, dest: string) =
  ## Copy a file
  ##
  ## If `dest` already exists, it is overwritten.
  verify garrow_file_system_copy_file(fs.handle, src.cstring, dest.cstring)

proc openInputStream*(fs: FileSystem, path: string): InputStream =
  ## Open a file for reading (sequential access)
  result.handle = verify garrow_file_system_open_input_stream(fs.handle, path.cstring)

proc openInputFile*(fs: FileSystem, path: string): SeekableInputStream =
  ## Open a file for reading with random access (seeking)
  result.handle = verify garrow_file_system_open_input_file(fs.handle, path.cstring)

proc isLocal*(fs: FileSystem): bool =
  ## True for the local disk file system (not a SubTreeFileSystem on top of it).
  $newGString(garrow_file_system_get_type_name(fs.handle), owned = true) == "local"

proc openReadable*(fs: FileSystem, path: string, memoryMap = true): SeekableInputStream =
  ## Open a file for random access. On the local file system the file is
  ## memory-mapped by default, so IPC and Feather readers hand out arrays that
  ## point into the mapped pages instead of copying them into heap buffers
  ## (compressed files are still decompressed into new buffers).
  ##
  ## Arrays read this way keep the mapping alive. Do not truncate or rewrite
  ## the file while they exist: reading a page that is gone raises SIGBUS.
  ## Pass `memoryMap = false` to read through ordinary file I/O instead.
  if memoryMap and fs.isLocal:
    let local =
      if path.startsWith("file://"):
        path["file://".len .. ^1].withoutDriveSlash
      else:
        path
    let handle = verify garrow_memory_mapped_input_stream_new(local.cstring)
    result.handle = cast[ptr GArrowSeekableInputStream](handle)
  else:
    result = fs.openInputFile(path)

proc openOutputStream*(fs: FileSystem, path: string): OutputStream =
  ## Open a file for writing (creates or truncates)
  result.handle = verify garrow_file_system_open_output_stream(fs.handle, path.cstring)

proc openAppendStream*(fs: FileSystem, path: string): OutputStream =
  ## Open a file for appending
  result.handle = verify garrow_file_system_open_append_stream(fs.handle, path.cstring)

# FIXME: not sure about these
proc readFile*(fs: FileSystem, path: string): seq[byte] =
  ## Read entire file contents as bytes
  let stream = fs.openInputFile(path)
  try:
    result = stream.readAll()
  finally:
    stream.close()

proc readText*(fs: FileSystem, path: string): string =
  ## Read entire file contents as a string
  let data = fs.readFile(path)
  result = newString(data.len)
  if data.len > 0:
    copyMem(addr result[0], unsafeAddr data[0], data.len)

proc writeFile*(fs: FileSystem, path: string, data: openArray[byte]) =
  ## Write bytes to a file (creates or overwrites)
  let stream = fs.openOutputStream(path)
  try:
    stream.write(data)
  finally:
    stream.close()

proc writeText*(fs: FileSystem, path: string, text: string) =
  ## Write a string to a file (creates or overwrites)
  let stream = fs.openOutputStream(path)
  try:
    stream.write(text)
  finally:
    stream.close()

proc appendFile*(fs: FileSystem, path: string, data: openArray[byte]) =
  ## Append bytes to a file
  let stream = fs.openAppendStream(path)
  try:
    stream.write(data)
  finally:
    stream.close()

proc appendText*(fs: FileSystem, path: string, text: string) =
  ## Append a string to a file
  let stream = fs.openAppendStream(path)
  try:
    stream.write(text)
  finally:
    stream.close()

# =============================================================================
# LocalFileSystem Implementation
# =============================================================================

proc newLocalFileSystem*(options: LocalFileSystemOptions): LocalFileSystem =
  ## Create a local filesystem with custom options
  new(result)
  let handle = garrow_local_file_system_new(options.handle)
  result.handle = cast[ptr GArrowFileSystem](handle)

proc newLocalFileSystem*(): LocalFileSystem =
  ## Create a local filesystem with default options
  ##
  ## Provides access to files on the local machine. Symlinks are automatically
  ## followed except when deleting entries.
  let options = newLocalFileSystemOptions()
  newLocalFileSystem(options)
