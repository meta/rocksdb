Fixed `MultiGet()` with `ReadOptions::async_io` reading synchronously through a `PosixFileSystem` on a thread where another `PosixFileSystem` instance had already set up its async read io_uring.
