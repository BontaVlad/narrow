# # --- Global Settings ---
# switch("backend", "cpp")
# # --- Silence Output ---
# switch("warnings", "off")   # Hides Nim compiler warnings
# switch("hints", "off")      # Hides Nim "Hint:" messages
# switch("passC", "-w")       # Hides all C++ compiler warnings

# Project paths ---
switch("path", "$projectDir/../src")

# Arrow GLib discovery, version checks and link flags live in
# src/narrow/core/sysdeps.nim, so they also apply to programs that use narrow
# as a dependency (Nim never loads a dependency's config.nims).

# --- Sanitizers ---
when defined(useSanitizers):
  switch("passL", "-fsanitize=address")
  switch("passC", "-fsanitize=address")
  switch("define", "useMalloc")
  switch("stacktrace", "on")
  switch("excessiveStackTrace", "on")
  switch("debuginfo", "on")

# --- Nimble integration ---
# begin Nimble config (version 2)
when withDir(thisDir(), system.fileExists("nimble.paths")):
  include "nimble.paths"
# end Nimble config
