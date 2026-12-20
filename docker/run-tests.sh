#!/usr/bin/env bash
# Container entrypoint: copy the read-only sources into the container, install
# the Nim dependencies, and run narrow's test suites. Arguments are just
# recipes to run (default: test-debug test-release).
set -euo pipefail

SRC=/src/narrow
WORK=/work/narrow

[[ -f "$SRC/narrow.nimble" ]] || {
  echo "error: mount the narrow checkout at $SRC (read-only is fine)" >&2
  exit 2
}

# Build outputs and host-specific Nimble state stay out of the copy.
mkdir -p "$WORK"
tar -C "$SRC" \
    --exclude=./nimcache --exclude=./nimble.paths --exclude=./nimble.develop \
    --exclude=./nimbledeps --exclude=./node_modules --exclude=./.git \
    -cf - . | tar -C "$WORK" -xf -
cd "$WORK"

echo "== $(. /etc/os-release && echo "$PRETTY_NAME")"
echo "== $(nim --version | head -1)"
echo "== Arrow GLib: arrow-glib $(pkg-config --modversion arrow-glib)," \
     "arrow-dataset-glib $(pkg-config --modversion arrow-dataset-glib)," \
     "parquet-glib $(pkg-config --modversion parquet-glib)"
echo "== GLib $(pkg-config --modversion glib-2.0)"

nimble install -y --depsOnly

recipes=("$@")
[[ ${#recipes[@]} -gt 0 ]] || recipes=(test-debug test-release)
status=0
for r in "${recipes[@]}"; do
  echo "== just $r"
  just "$r" || { echo "FAILED: just $r" >&2; status=1; }
done
exit "$status"
