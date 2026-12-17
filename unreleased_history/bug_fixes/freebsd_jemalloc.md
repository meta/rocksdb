Fixed building with jemalloc (`ROCKSDB_JEMALLOC`) on FreeBSD, where `<malloc_np.h>` provides jemalloc's API without its macros, and made CMake's `WITH_JEMALLOC` take effect on FreeBSD.
