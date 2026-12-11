package org.rocksdb.japigen;

import java.util.List;
import java.util.Map;

public record Item(String comment, Map<String, List<List<String>>> records, CFunction fn) {}
