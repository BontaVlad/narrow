## Bindings whose C signature differs between supported Arrow GLib releases.
##
## `generated.nim` is generated from the oldest supported headers
## (`MinArrowGlib`). A function whose signature changed in a later release is
## removed from `generated.nim` and declared here once per signature, picked
## with `arrowAtLeast`. `abi_check.c` checks every declaration here against
## the installed headers at build time, so a mismatch fails the build instead
## of corrupting the call at run time.
##
## Included by `ffi.nim` after `generated.nim`, whose types it uses.

when arrowAtLeast(25, 0):
  # 25.0 added null_placement (GH-38558).
  proc garrow_sort_key_new*(
    target: cstring,
    order: GArrowSortOrder,
    null_placement: GArrowNullPlacement,
    error: ptr ptr GError,
  ): ptr GArrowSortKey {.cdecl, importc: "garrow_sort_key_new".}
else:
  proc garrow_sort_key_new*(
    target: cstring, order: GArrowSortOrder, error: ptr ptr GError
  ): ptr GArrowSortKey {.cdecl, importc: "garrow_sort_key_new".}
