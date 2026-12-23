when defined(useFuthark):
  import os
  import futhark

  importc:
    compilerArg gorge(
      "pkg-config --cflags-only-I arrow-glib parquet-glib gobject-2.0 glib-2.0"
    )
    # we need it for glong definitionts and other types
    path gorge("pkg-config --variable=includedir glib-2.0") & "/glib-2.0" & "/glib"
    "gtypes.h"
    "gobject/gobject.h"
    path gorge("pkg-config --variable=includedir arrow-glib") & "/arrow-glib"
    "arrow-glib.h"
    path gorge("pkg-config --variable=includedir parquet-glib") & "/parquet-glib"
    "parquet-glib.h"

    path gorge("pkg-config --variable=includedir arrow-dataset-glib") &
      "/arrow-dataset-glib"
    "arrow-dataset-glib.h"

    outputPath currentSourcePath.parentDir / "generated.nim"
else:
  # Compiler/linker flags and the Arrow GLib version come from sysdeps, so
  # programs importing narrow need no pkg-config flags of their own.
  import ./sysdeps
  export sysdeps

  # GLib's 64-bit types are `long` on Linux and macOS, where the bindings are
  # generated, but `long long` on Windows, where `long` has only 32 bits.
  # `nimble generate` makes the bindings use these two names.
  when defined(windows):
    type
      clong64 = int
      culong64 = uint
  else:
    type
      clong64 = clong
      culong64 = culong

  # Generated from the oldest supported headers (MinArrowGlib); bindings whose
  # signature changed since then live in compat.nim. After regenerating, delete
  # every function compat.nim declares from generated.nim.
  include "generated.nim"
  include "compat.nim"

  static:
    doAssert sizeof(gint64) == 8 and sizeof(guint64) == 8
    doAssert sizeof(gsize) == sizeof(pointer)

  when not defined(nimsuggest):
    {.compile: "abi_check.c".}

  proc g_type_name*(gtype: GType): cstring {.cdecl, importc: "g_type_name".}

  proc g_type_check_instance_is_a*(
    instance: ptr GTypeInstance, iface_type: GType
  ): gboolean {.cdecl, importc: "g_type_check_instance_is_a".}
