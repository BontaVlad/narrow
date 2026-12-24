import nimib, nimibook
import ../cookbook_theme
import narrow

nbInit(theme = useCookbook)

nbText: """
# Installation

narrow wraps the Apache Arrow GLib C library. You need Nim, the Arrow GLib
development files, and `pkg-config`. This chapter lists the packages for each
system and runs a first program.

## Install the system libraries

At compile time narrow asks `pkg-config` for compiler and linker flags, so
your program needs no flags of its own. It requires `arrow-glib`,
`parquet-glib`, and `arrow-dataset-glib` 24.0.0 or newer, all from the same
Arrow release, plus GLib and GObject 2.0.

On Ubuntu or Debian, Arrow GLib comes from Apache's package repository. Add it
as described in [Apache's instructions](https://arrow.apache.org/install/),
then run:

```bash
sudo apt install libarrow-glib-dev libparquet-glib-dev \
  libarrow-dataset-glib-dev pkg-config
```

On Arch Linux, install `apache-arrow-glib` from the AUR.

On macOS:

```bash
brew install apache-arrow-glib pkg-config
```

The formula includes all three Arrow modules and GLib. On Windows, open a
MSYS2 UCRT64 terminal and run:

```bash
pacman -S mingw-w64-ucrt-x86_64-gcc mingw-w64-ucrt-x86_64-pkgconf \
  mingw-w64-ucrt-x86_64-glib2 mingw-w64-ucrt-x86_64-arrow
```

Arrow GLib is also available from conda:
`conda install -c conda-forge arrow-c-glib`.
"""

nbText: """
## Install the package

narrow needs Nim 2.2.6 or later. Install it with Nimble:

```bash
nimble install narrow
```

Or add it to your `.nimble` file with `requires "narrow >= 0.1.1"`. This book
describes the `main` branch; to install that instead of the latest release, use
`nimble install "narrow@#head"`.

## Check the Arrow GLib version

narrow supports Arrow GLib 24.0.0 and newer, and is tested up to 27.0.0.
A newer release builds with a warning. An older release or a missing package
stops the build with an error that lists the packages to install. Arrow
modules from different releases also stop it, and the error names the
versions found.

## Run a first program

Create a schema with two fields, fill it with arrays, and print the table.
This checks that Nim finds narrow, the compiler finds the headers, and the
linker and loader find the shared libraries.
"""

nbCodeInBlock:
  let schema = newSchema([
    newField[int32]("id"),
    newField[string]("name"),
  ])
  let table = newArrowTable(schema,
    newArray(@[1'i32, 2]),
    newArray(@["ada", "linus"]))
  echo table.schema
  echo table

nbText: """
Compile and run it with the usual Nim command:

```bash
nim c -r app.nim
```

The schema prints the two fields, and the table prints one column per field.
If compilation fails with a `pkg-config` message, the Arrow packages are not
installed or not on `PKG_CONFIG_PATH`.

## Build against a non-standard prefix

If the Arrow libraries are installed outside the standard prefix, add their
`lib/pkgconfig` directory to `PKG_CONFIG_PATH`. For a private install outside
the linker search path, also pass `-d:narrowRpath` so the binary embeds the
library directory as an rpath. Distribution packages should leave it off.

To link statically, pass `-d:narrowStatic`. To skip `pkg-config` entirely
(for example with vcpkg or Conan), pass `-d:narrowNoPkgConfig` together with
`-d:narrowArrowVersion=26.0.1`, and supply `--passC` and `--passL` yourself.
"""

nbSave
