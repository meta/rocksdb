package org.rocksdb.ffm;

import java.lang.foreign.MemorySegment;
import java.lang.foreign.SegmentAllocator;

abstract class DBContext {
  protected final SegmentAllocator allocator;
  protected final DisposalFrame disposal;
  protected final MemorySegment db;

  protected DBContext(SegmentAllocator allocator, DisposalFrame disposal, MemorySegment db) {
    this.allocator = allocator;
    this.disposal = disposal;
    this.db = db;
  }
}
