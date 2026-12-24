<div align="center">
  <img alt="narrow logo" src="narrow.svg" height="130">
  <br><br>
  <a href="https://github.com/BontaVlad/narrow/actions/workflows/tests.yml"><img src="https://github.com/BontaVlad/narrow/actions/workflows/tests.yml/badge.svg?branch=main" alt="Tests"></a>
  <a href="https://github.com/BontaVlad/narrow/actions/workflows/docs.yml"><img src="https://github.com/BontaVlad/narrow/actions/workflows/docs.yml/badge.svg?branch=main" alt="Docs"></a>
</div>

# narrow

[Apache Arrow](https://arrow.apache.org/) for Nim: typed columnar arrays and
tables, fast file formats, and Arrow's own query engine.

```nim
import narrow

let trips = newArrowTable(@[
  (city: "Oslo", km: 12.5),
  (city: "Lima", km: 7.0),
  (city: "Oslo", km: 3.5),
])

let perCity = trips
  .groupBy("city")
  .aggregate([(field: "km", fn: "sum", output: "total")])
  .sortBy([("total", Descending)])

for i in 0 ..< perCity.nRows:
  echo perCity["city", string][i], ": ", perCity["total", float64][i], " km"
```

```
Oslo: 16.0 km
Lima: 7.0 km
```

**[Cookbook](https://bontavlad.github.io/narrow/cookbook/cookbook.html)** ·
**[API reference](https://bontavlad.github.io/narrow/)**

## Features

- **Data types:** numbers, strings, binary, decimals, dates and times, lists,
  structs, maps, unions, and dictionary and run-end encoded arrays
- **Files:** read and write Parquet, CSV, Feather and Arrow IPC; read
  line-delimited JSON; scan and write partitioned datasets
- **Queries:** filter expressions, grouping, joins, sorting, casts, Arrow's
  compute functions, and Acero query plans
- **Interop:** exchange data with other Arrow libraries through the C data
  interface
- **Memory:** Nim's ARC/ORC releases Arrow objects for you

narrow wraps the Arrow GLib C API, so the work is done by the Arrow C++
libraries.

## Installation

narrow needs Nim 2.2.6 or newer, a C compiler, `pkg-config`, and version 24 or
newer of three Arrow libraries: `arrow-glib`, `parquet-glib` and
`arrow-dataset-glib`.

### 1. Install Arrow

**Ubuntu and Debian:** Arrow GLib comes from
[Apache's package repository](https://arrow.apache.org/install/), so add that
first:

```bash
sudo apt update
sudo apt install -y ca-certificates lsb-release wget
wget https://packages.apache.org/artifactory/arrow/$(lsb_release --id --short | tr 'A-Z' 'a-z')/apache-arrow-apt-source-latest-$(lsb_release --codename --short).deb
sudo apt install -y ./apache-arrow-apt-source-latest-$(lsb_release --codename --short).deb
sudo apt update
sudo apt install -y libarrow-glib-dev libparquet-glib-dev libarrow-dataset-glib-dev pkg-config
```

**Arch Linux:** install
[`apache-arrow-glib`](https://aur.archlinux.org/packages/apache-arrow-glib)
from the AUR.

**macOS:**

```bash
brew install apache-arrow-glib pkg-config
```

**Windows:** install [MSYS2](https://www.msys2.org/), open an **MSYS2 UCRT64**
terminal, and run:

```bash
pacman -S mingw-w64-ucrt-x86_64-gcc mingw-w64-ucrt-x86_64-pkgconf mingw-w64-ucrt-x86_64-glib2 mingw-w64-ucrt-x86_64-arrow
```

Build and run your programs from that terminal too, because the compiler,
`pkg-config` and the Arrow DLLs are only on its path.

### 2. Install narrow

```bash
nimble install narrow
```

Or add it to your `.nimble` file:

```nim
requires "narrow >= 0.1.0"
```

This README and the documentation describe the `main` branch. To install that
instead of the latest release, use `nimble install "narrow@#head"`.

### 3. Compile

Your program needs no extra flags. narrow asks `pkg-config` for them, and stops
with the packages to install if a library is missing or too old:

```bash
nim c -r app.nim
```

For static linking or libraries in unusual places, see the cookbook's
[installation page](https://bontavlad.github.io/narrow/cookbook/basics/installation.html).

## Usage

`import narrow` gives you everything. These examples continue from the `trips`
table above.

### Arrays and tables

```nim
let distances = newArray(@[5'i32, 8, 13])
echo distances.sum, " ", distances[1]   # 26 8

# A builder can add nulls.
var builder = newArrayBuilder[string]()
builder.append("Ada")
builder.appendNull()
let names = builder.finish()
echo names.isNull(1)                    # true

# Build a table column by column, with an explicit schema.
let schema = newSchema([newField[int32]("km"), newField[string]("driver")])
let drivers = newArrowTable(schema, newArray(@[5'i32, 8]), names)
```

### Parquet

```nim
writeTable(trips, "trips.parquet")

let everything = readTable("trips.parquet")
let cities = readTable("trips.parquet", @["city"])            # some columns
let longTrips = readTable("trips.parquet", filter = col("km") > 5.0)
```

### CSV

```nim
import std/options

writeCsv("trips.csv", trips)

let fromCsv = readCSV("trips.csv")
let semicolons = readCSV("trips.csv", newCsvReadOptions(delimiter = some(';')))
```

### Filtering

```nim
let far = trips.filterTable(
  (col("km") >= 5.0) and col("city").startsWith("O"))
echo far.nRows   # 1
```

The [cookbook](https://bontavlad.github.io/narrow/cookbook/cookbook.html) covers
the rest, including joins, datasets, streaming, nested types and query plans.
Its examples run every time it is built.

## Project status

narrow is under active development, and its API may change before a stable
release. Every change is tested on Linux and Windows. macOS is
supported, but not tested automatically.

## Development

You need [just](https://github.com/casey/just) and, for the default
AddressSanitizer build, clang.

```bash
git clone https://github.com/BontaVlad/narrow.git
cd narrow
nimble install --depsOnly

just test             # all tests
just test-debug-par   # the same, in parallel
just docker-matrix    # against every supported Arrow release, in Docker
just                  # list all commands
```

### Cookbook

The [cookbook](docs/cookbook/book) is a
[nimibook](https://github.com/pietroppeter/nimibook). Building it compiles and
runs every snippet, so a broken recipe fails the build. On Linux it also needs
PCRE1 (`libpcre3` on Ubuntu, `pcre` on Arch).

```bash
nimble install nimibook
just cookbook                        # whole book, into docs/cookbook/cookbook.html
just cookbook-page files/csv_files   # only the pages you are editing
```

### Bindings

[Futhark](https://github.com/PMunch/futhark) generates the C bindings in
`src/narrow/core/generated.nim`. Regenerate them only to pick up a newer Arrow
C API:

```bash
nimble generate
```

## License

narrow is released under the [MIT License](LICENSE). It is built on
[Arrow GLib](https://arrow.apache.org/docs/c_glib/),
[GLib and GObject](https://docs.gtk.org/) and Futhark.
