## Build-time discovery of the system libraries narrow binds.
##
## narrow links the Apache Arrow GLib libraries (`arrow-glib`,
## `arrow-dataset-glib`, `parquet-glib`) installed on the system. This module
## is the only place that talks to the build environment. At compile time it:
##
## * asks pkg-config for the libraries' version and stops the build with an
##   actionable message if they are missing, older than `MinArrowGlib`, or
##   come from different Arrow releases;
## * adds the compiler and linker flags pkg-config reports, so programs that
##   import narrow need no flags of their own;
## * exports `ArrowGlibVersion` and `arrowAtLeast` so bindings that differ
##   between Arrow releases can be selected with `when`.
##
## Use `ArrowGlibVersion`, never the `GARROW_VERSION_*` constants in
## `generated.nim`: those record the headers the bindings were generated from,
## not the library being built against.
##
## pkg-config is found through the `PKG_CONFIG` environment variable (default
## `pkg-config`) and honours `PKG_CONFIG_PATH`, `PKG_CONFIG_LIBDIR` and
## `PKG_CONFIG_SYSROOT_DIR`, so cross-compiling and non-system installs work
## the usual way.
##
## Defines:
##
## * `-d:narrowArrowVersion=25.0.1` – use this version instead of asking
##   pkg-config (flags still come from pkg-config).
## * `-d:narrowNoPkgConfig` – do not run pkg-config at all; supply
##   `--passC`/`--passL` yourself (vendored, vcpkg or Conan builds). Requires
##   `narrowArrowVersion`.
## * `-d:narrowStatic` – link statically (`pkg-config --static`).
## * `-d:narrowRpath` – embed the libraries' directory as an rpath, for
##   installs outside the default linker search path (e.g. a private prefix).
##   Distribution packages should not use it.

import std/[macros, os, strutils]

const
  MinArrowGlib* = (major: 24, minor: 0, patch: 0)
    ## Oldest Arrow GLib release narrow supports.
  MaxTestedArrowGlib* = (major: 27, minor: 0, patch: 0)
    ## Newest Arrow GLib release narrow is tested against. Newer releases
    ## build with a warning.
  ArrowGlibModules = "arrow-glib arrow-dataset-glib parquet-glib"

  narrowArrowVersion {.strdefine.} = ""

type ArrowGlibVer* = tuple[major, minor, patch: int]

proc `$`*(v: ArrowGlibVer): string =
  $v.major & "." & $v.minor & "." & $v.patch

proc parseVersion(s: string): ArrowGlibVer {.compileTime.} =
  ## Parses "26.0.1" (and tolerates "26.0.1-SNAPSHOT" or "26.0").
  let parts = s.strip().split({'.', '-'})
  if parts.len < 2:
    error("narrow: cannot parse Arrow GLib version '" & s & "'")
  try:
    result.major = parseInt(parts[0])
    result.minor = parseInt(parts[1])
    if parts.len > 2 and parts[2].len > 0 and parts[2][0] in Digits:
      result.patch = parseInt(parts[2])
  except ValueError:
    error("narrow: cannot parse Arrow GLib version '" & s & "'")

const installHint = """
Install the Arrow GLib development files (Arrow GLib >= """ & $MinArrowGlib &
  """):
  Arch Linux:     AUR package apache-arrow-glib
  Debian/Ubuntu:  libarrow-glib-dev libarrow-dataset-glib-dev libparquet-glib-dev
                  (from https://arrow.apache.org/install/)
  macOS:          brew install apache-arrow-glib
  MSYS2:          pacman -S mingw-w64-ucrt-x86_64-arrow
  conda:          conda install -c conda-forge arrow-c-glib
If they are installed in a non-standard prefix, add its lib/pkgconfig
directory to PKG_CONFIG_PATH. To configure the build by hand instead, see
-d:narrowNoPkgConfig in narrow/core/sysdeps.nim."""

when defined(nimsuggest):
  # nimsuggest re-evaluates this module on every keystroke; never shell out.
  const ArrowGlibVersion*: ArrowGlibVer =
    when narrowArrowVersion.len > 0: parseVersion(narrowArrowVersion)
    else: MinArrowGlib
elif defined(narrowNoPkgConfig):
  when narrowArrowVersion.len == 0:
    {.error: "narrow: -d:narrowNoPkgConfig needs -d:narrowArrowVersion=X.Y.Z " &
      "to know which Arrow GLib API to bind".}
  const ArrowGlibVersion*: ArrowGlibVer = parseVersion(narrowArrowVersion)
else:
  const pkgConfig = quoteShell(getEnv("PKG_CONFIG", "pkg-config"))

  proc pkgConfigRun(args: string): string {.compileTime.} =
    let (output, code) = gorgeEx(pkgConfig & " " & args)
    if code != 0:
      error("narrow: `pkg-config " & args & "` failed:\n" & output.strip() &
        "\n\n" & installHint)
    output.strip()

  const detected = block:
    # One version per module: arrow-glib, arrow-dataset-glib and parquet-glib
    # from different Arrow releases would link but mix ABIs.
    let versions = pkgConfigRun("--modversion " & ArrowGlibModules).splitLines()
    let modules = ArrowGlibModules.splitWhitespace()
    # `nim check` skips commands and reports success without any output.
    let skipped = versions == @[""]
    for i in 1 ..< versions.len:
      if parseVersion(versions[i]) != parseVersion(versions[0]):
        error("narrow: Arrow GLib libraries come from different releases: " &
          modules[0] & " " & versions[0] & ", " & modules[i] & " " &
          versions[i] & ". Install them from one Arrow release.")
    if skipped: MinArrowGlib else: parseVersion(versions[0])

  const ArrowGlibVersion*: ArrowGlibVer =
    when narrowArrowVersion.len > 0: parseVersion(narrowArrowVersion)
    else: detected

  const
    staticFlag = when defined(narrowStatic): " --static" else: ""
    arrowCflags = pkgConfigRun("--cflags " & ArrowGlibModules)
    arrowLibs = pkgConfigRun("--libs" & staticFlag & " " & ArrowGlibModules)
  {.passC: arrowCflags.}
  {.passL: arrowLibs.}

  when defined(narrowRpath) and not defined(windows):
    const libdir = pkgConfigRun("--variable=libdir arrow-glib")
    {.passL: "-Wl,-rpath," & quoteShell(libdir).}

when ArrowGlibVersion < MinArrowGlib:
  {.error: "narrow needs Arrow GLib >= " & $MinArrowGlib & ", found " &
    $ArrowGlibVersion & ".\n" & installHint.}
elif (ArrowGlibVersion.major, ArrowGlibVersion.minor) >
    (MaxTestedArrowGlib.major, MaxTestedArrowGlib.minor):
  {.warning: "narrow is tested up to Arrow GLib " & $MaxTestedArrowGlib &
    ", building against " & $ArrowGlibVersion & ".".}

template arrowAtLeast*(wantMajor, wantMinor: static int): bool =
  ## True when building against Arrow GLib `wantMajor.wantMinor` or newer. Use
  ## it with `when` to pick bindings for APIs that changed between releases.
  (ArrowGlibVersion.major, ArrowGlibVersion.minor) >= (wantMajor, wantMinor)

# Hand the detected version to C, so `abi_check.c` can confirm it matches the
# headers actually being compiled against.
{.passC: "-DNARROW_ARROW_GLIB_MAJOR=" & $ArrowGlibVersion.major &
  " -DNARROW_ARROW_GLIB_MINOR=" & $ArrowGlibVersion.minor.}
