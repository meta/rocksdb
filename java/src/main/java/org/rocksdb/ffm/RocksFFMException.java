package org.rocksdb.ffm;

import static java.lang.foreign.MemorySegment.NULL;
import static java.nio.charset.StandardCharsets.UTF_8;

import java.lang.foreign.MemorySegment;
import java.lang.foreign.ValueLayout;
import java.util.function.Function;

public class RocksFFMException extends Exception {
  public RocksFFMException(final String msg) {
    super(msg);
  }

  static String getCallingMethodName() {
    return StackWalker.getInstance().walk(frames
        -> frames.skip(2)
            .findFirst()
            .map(f -> f.getClassName() + "." + f.getMethodName())
            .orElse("Unknown method"));
  }

  static void throwOnError(MemorySegment errPtr) throws RocksFFMException {
    MemorySegment error = errPtr.get(ValueLayout.ADDRESS, 0L);
    if (error.address() != NULL.address()) {
      error = error.reinterpret(Long.MAX_VALUE);
      String message = error.getString(0, UTF_8);
      String methodName = getCallingMethodName();
      throw new RocksFFMException(String.format("%s() %s", methodName, message));
    }
  }
}
