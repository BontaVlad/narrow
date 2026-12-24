# # --- Global Settings ---
# switch("backend", "cpp")
# # --- Silence Output ---
# switch("warnings", "off")   # Hides Nim compiler warnings
# switch("hints", "off")      # Hides Nim "Hint:" messages
# switch("passC", "-w")       # Hides all C++ compiler warnings

# Project paths ---
switch("path", "$projectDir/../src")

# Warnings in this repository are errors; Nim has no switch for all of them.
# "User" is left out: a new Arrow release must not break the build just because
# sysdeps.nim warns that it is untested. Third-party packages are unaffected.
for warning in [
  "AboveMaxSizeSet", "AmbiguousLink", "AnyEnumConv", "BareExcept",
  "BrokenLink", "CannotOpen", "CannotOpenFile", "CaseTransition", "CastSizes",
  "CommentXIgnored", "ConfigDeprecated", "CStringConv", "CycleCreated",
  "Deprecated", "Destructor", "DotLikeOps", "EachIdentIsTuple", "Effect",
  "EnumConv", "FieldXNotSupported", "FileChanged", "GcMem", "GcUnsafe",
  "GcUnsafe2", "GlobalVarConstructorTemporary", "HoleEnumConv",
  "IgnoredSymbolInjection", "ImplicitCyclicImport", "ImplicitDefaultValue",
  "ImplicitRangeConversion", "ImplicitTemplateRedefinition", "IndexCheck",
  "InheritFromException", "InvalidCmpOp", "LanguageXNotSupported",
  "LargeStackObject", "LockLevel", "LongLiterals", "NotCmp",
  "ObservableStores", "OctalEscape", "ProveField", "ProveIndex", "ProveInit",
  "PtrToCstringConv", "RedefinitionOfLabel", "ResultShadowed", "ResultUsed",
  "SmallLshouldNotBeUsed", "Spacing", "StdPrefix", "StmtListLambda",
  "StrictNotNil", "SystemRangeConversion", "TupleTypePragma", "TypelessParam",
  "Uninit", "UnknownMagic", "UnknownNotes", "UnknownSubstitutionX",
  "UnnamedBreak", "UnreachableCode", "UnreachableElse", "UnreachableExcept",
  "UnsafeCode", "UnsafeDefault", "UnsafeSetLen", "UnusedImport",
  "UnusedImportdoc", "UseBase", "warnRstStyle", "WriteToForeignHeap",
  "XIsNeverRead", "XmightNotBeenInit"
]:
  switch("warningAsError", warning & ":on")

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
