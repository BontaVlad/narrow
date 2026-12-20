/* Build-time checks that narrow's view of the Arrow GLib C API matches the
 * headers it is compiled against.
 *
 * narrow's bindings are declared from Nim without the real headers, so the C
 * compiler never compares them with the installed prototypes. This file is
 * compiled against those headers and fails the build when:
 *   - sysdeps.nim detected a different Arrow GLib version than the headers
 *     carry (e.g. pkg-config and the include path point at different installs);
 *   - a binding in compat.nim no longer matches the installed prototype.
 * It emits no code. */

#include <arrow-glib/arrow-glib.h>

#if !defined(NARROW_ARROW_GLIB_MAJOR) || !defined(NARROW_ARROW_GLIB_MINOR)
#error "narrow: NARROW_ARROW_GLIB_MAJOR/MINOR are set by narrow/core/sysdeps.nim"
#endif

#if NARROW_ARROW_GLIB_MAJOR != GARROW_VERSION_MAJOR || \
    NARROW_ARROW_GLIB_MINOR != GARROW_VERSION_MINOR
#error "narrow: configured for a different Arrow GLib release than the headers \
being compiled against; check PKG_CONFIG_PATH and -d:narrowArrowVersion"
#endif

#if defined(__GNUC__) || defined(__clang__)
#define NARROW_SAME_SIGNATURE(fn, type) \
  _Static_assert(__builtin_types_compatible_p(__typeof__(&fn), type), \
                 "narrow: compat.nim binding for " #fn \
                 " does not match the installed header")

/* Keep in sync with compat.nim. */
#if GARROW_VERSION_CHECK(25, 0, 0)
NARROW_SAME_SIGNATURE(garrow_sort_key_new,
                      GArrowSortKey *(*)(const gchar *, GArrowSortOrder,
                                         GArrowNullPlacement, GError **));
#else
NARROW_SAME_SIGNATURE(garrow_sort_key_new,
                      GArrowSortKey *(*)(const gchar *, GArrowSortOrder,
                                         GError **));
#endif
#endif
