import nimib, nimibook
import ../cookbook_theme
import narrow
import std/[os, tempfiles]
from std/algorithm import sorted

nbInit(theme = useCookbook)

nbText: """
# Filesystems and Compression

`FileSystem` is Arrow's portable file API. The same calls work on local disk
and on remote stores such as S3. This page covers writing and reading files,
listing folders, file info, and compressed streams; the S3 example at the
end is not run.
"""

nbCode:
  let dir = createTempDir("narrow", "cookbook")

nbText: """
## Write and read a file

`writeText` creates or overwrites a file from a string, and `readText`
returns the whole file as a string. Use `writeFile` and `readFile` for
bytes, and `appendText` to add to an existing file.
"""

nbCodeInBlock:
  let fs = newLocalFileSystem()
  let path = dir / "notes.txt"
  fs.writeText(path, "first line\nsecond line")
  echo fs.readText(path)

nbText: """
## List files in a directory

`newFileSelector` describes which paths to list; pass `recursive = true` to
descend into subfolders. `getFileInfos` returns `FileInfo` values, so filter
with `isFile` and print paths relative to the base folder.
"""

nbCodeInBlock:
  let fs = newLocalFileSystem()
  let base = dir / "listing"
  fs.createDir(base / "sub")
  fs.writeText(base / "a.txt", "alpha")
  fs.writeText(base / "sub" / "b.txt", "beta")

  let selector = newFileSelector(base, recursive = true)
  var names: seq[string]
  for info in fs.getFileInfos(selector):
    if info.isFile:
      names.add info.path.relativePath(base)
  echo names.sorted

nbText: """
## Get file info

`getFileInfo` returns a `FileInfo` with `exists`, `isFile`, `isDir`, `size`
and `extension`. A missing path does not raise; `exists` is false.
"""

nbCodeInBlock:
  let fs = newLocalFileSystem()
  let path = dir / "ticket.txt"
  fs.writeText(path, "12345")
  let info = fs.getFileInfo(path)
  echo info.exists, " ", info.isFile, " ", info.extension, " ", info.size
  echo "missing: ", fs.getFileInfo(dir / "nope.txt").exists

nbText: """
## Copy, move and delete a file

`copyFile` overwrites the destination if it exists, `move` renames or moves,
and `deleteFile` removes a regular file. Each raises if the path is missing.
"""

nbCodeInBlock:
  let fs = newLocalFileSystem()
  let src = dir / "draft.txt"
  fs.writeText(src, "draft")

  let copy = dir / "copy.txt"
  fs.copyFile(src, copy)
  echo "copy: ", fs.getFileInfo(copy).exists

  let moved = dir / "final.txt"
  fs.move(copy, moved)
  echo "old: ", fs.getFileInfo(copy).exists,
    " new: ", fs.getFileInfo(moved).exists

  fs.deleteFile(moved)
  echo "deleted: ", not fs.getFileInfo(moved).exists

nbText: """
## Read and write a compressed stream

`openCompressedOutputStream` and `openCompressedInputStream` wrap a file
stream with compression. The codec comes from the path extension, so `.gz`
means gzip and you write and read plain text through the stream. `with`
closes the stream at the end of its block; without it, call `close` before
reading the file.
"""

nbCodeInBlock:
  let fs = newLocalFileSystem()
  let path = dir / "notes.txt.gz"
  with fs.openCompressedOutputStream(path), outStream:
    outStream.write("compressed text")
  with fs.openCompressedInputStream(path), inStream:
    echo inStream.readAllString()

nbText: """
## Choose the codec yourself

Pass a `Codec` when the file name has no useful extension.
`newCodec(GARROW_COMPRESSION_TYPE_ZSTD)` builds a ZSTD codec, and
`codec.name` reports its name.
"""

nbCodeInBlock:
  let fs = newLocalFileSystem()
  let codec = newCodec(GARROW_COMPRESSION_TYPE_ZSTD)
  let path = dir / "data.bin"
  with fs.openCompressedOutputStream(path, codec), outStream:
    outStream.write("zstd text")
  with fs.openCompressedInputStream(path, codec), inStream:
    echo inStream.readAllString()
  echo "codec: ", codec.name

nbText: """
## Use S3

The same file calls work on S3 after Arrow is built with S3 support and
given credentials in the environment. This snippet is not run here: it
needs network access. Call `initializeS3()` before creating the filesystem
and `finalizeS3()` when done; `newDataset` accepts an `s3://` path too.

```nim
import narrow

initializeS3()
let fs = newFileSystem("s3://my-bucket/prefix")
fs.writeText("notes/hello.txt", "hello")
echo fs.readText("notes/hello.txt")

let ds = newDataset("s3://my-bucket/trips")
echo ds.toTable().nRows

finalizeS3()
```
"""

removeDir(dir)

nbSave
