package org.rocksdb.ffm;

import java.io.Serializable;
import java.lang.foreign.MemorySegment;
import java.lang.foreign.ValueLayout;

import static java.lang.foreign.MemorySegment.NULL;
import static java.nio.charset.StandardCharsets.UTF_8;

public class RocksFFMException extends Exception implements Serializable {
  private static final long serialVersionUID = -4829104758291048271L;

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
