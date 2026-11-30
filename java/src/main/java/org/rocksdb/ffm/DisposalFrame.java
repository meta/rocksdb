package org.rocksdb.ffm;

import java.util.ArrayList;
import java.util.List;

public class DisposalFrame implements AutoCloseable {

  @FunctionalInterface
  public interface Resource {
    void dispose();
  }

  private final List<Resource> resources = new ArrayList<>();

  @Override
  public void close() {
    for (Resource resource : resources) {
      resource.dispose();
    }
    resources.clear();
  }

  public void record(Resource resource) {
    resources.add(resource);
  }
}
