package org.rocksdb.japigen;

import java.util.HashMap;
import java.util.List;
import java.util.Map;

public class AllRecords {
  private final Map<String, List<List<String>>> records = new HashMap<>();

  public void addRecords(Map<String, List<List<String>>> records) {
    this.records.putAll(records);
  }

  public List<List<String>> record(String recordName) {
    return records.get(recordName);
  }
}
