package org.rocksdb.japigen;

import java.util.*;
import org.rocksdb.japigen.function.AnalysedFunction;
import org.rocksdb.japigen.function.Receiver;

public class AllClasses {
  private final Map<String, AnalysedClass> analysedClasses = new HashMap<>();
  private final List<AnalysedFunction> orphans = new ArrayList<>();

  public void addFunction(AnalysedFunction function, AllRecords records) {
    var functionType = function.canonicalType();
    var cAPIFunctionPrefix = function.cAPIFunctionPrefix();
    if (function instanceof Receiver receiver && functionType.isPresent()) {
      String canonicalType = functionType.get();
      AnalysedClass analysedClass = analysedClasses.get(canonicalType);
      if (analysedClass == null) {
        var matchingRecord = records.record(canonicalType);
        if (matchingRecord == null) {
          System.err.printf("NO matching record for type %s\n", canonicalType);
        } else {
          System.err.printf("Matching record for type %s\n", canonicalType);
        }
        analysedClass = AnalysedClass.of(canonicalType, cAPIFunctionPrefix.get(), matchingRecord);
        assert analysedClass.getCanonicalType().equals(canonicalType);
        analysedClasses.put(canonicalType, analysedClass);
      }
      analysedClass.addReceiver(receiver);
    } else {
      orphans.add(function);
    }
  }

  public List<AnalysedClass> analysedClasses() {
    return new ArrayList<>(analysedClasses.values());
  }

  public List<AnalysedFunction> orphans() {
    return new ArrayList<>(orphans);
  }
}
