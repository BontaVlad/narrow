import std/[os, strformat, strutils, sequtils, parseutils]

version       = "0.1.0"
author        = "Sergiu Vlad Bonta"
description   = "A Nim wrapper around the Apache Arrow C API."
license       = "MIT"
srcDir        = "src"
installExt    = @["nim", "c"]

requires "nim >= 2.2.6"
requires "unittest2 >= 0.2.3"

# Only for the benchmarks, so installing narrow doesn't pull it in.
taskRequires "benchmark", "criterion >= 0.3.1"

task test, "Run the test suite":
  for file in walkDirRec("tests"):
    if file.endsWith(".nim") and file.startsWith("tests/test_"):
      let name = file.splitFile.name
      exec fmt"nim c --verbosity:0 --hints:off --mm:orc -o:nimcache/tests/{name} {file}"
      exec fmt"./nimcache/tests/{name}"

task benchmark, "Install criterion and run all benchmarks":
  exec "just benchmark"

task generate, "Generate bindings":
  # Futhark is required only for binding generation, not for normal use
  exec "nimble install -y futhark"
  exec "nim c --maxLoopIterationsVM=10000000000 -d:useFuthark -d:nodeclguards:true -d:exportall:true -r src/narrow.nim"

task format, "Recursively format all Nim files in a specific directory":
  let directory = "src"
  for file in walkDirRec(directory):
    if file.endsWith(".nim"):
      let output = gorge(fmt"nph {file}")
      if len(output) > 0:
        echo output

task docs, "Generate documentation with runnable examples":
  # narrow/core/sysdeps adds the Arrow GLib flags for the runnable examples.
  exec "nim doc --project --outdir:docs src/narrow.nim"
