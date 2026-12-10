package org.rocksdb.japigen;

import java.util.List;
import java.util.Map;

public record CFunction(String comment, String kind, String name, String receiver_type,
    String receiver_name, String return_type, String value_type, String value_name,
    String value_expr, String field, String expr, String len_type, String len_name,
    String call_expr, List<Map<String, String>> params, List<String> method_args,
    List<List<String>> comments, Map<String, List<List<String>>> records) {}
