package org.rocksdb.japigen;

import com.fasterxml.jackson.core.JsonParser;
import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.File;
import java.io.IOException;
import java.nio.file.Path;
import java.util.*;
import org.rocksdb.japigen.function.AnalysedFunction;

public class Generator {
  private final Config config;

  public Generator(Config config) {
    this.config = config;
  }

  public static void generate(Config config) throws IOException {
    new Generator(config).generate();
  }

  private void generate() throws IOException {
    Input input = new Input();
    input.analyseFunctions();
    AllClasses classes = new AllClasses();
    for (AnalysedFunction function : input.functions()) {
      classes.addFunction(function, input.allRecords);
    }
    System.err.printf("%d orphan functions\n", classes.orphans().size());

    for (AnalysedClass analysedClass : classes.analysedClasses()) {
      boolean createConstructor =
          !config.noConstructor().contains(analysedClass.getCanonicalType());
      StringBuilder sb = new StringBuilder();
      sb.append(String.format("// %s\n", config.banner()));
      analysedClass.formatClass(
          sb, config.jextractClass(), config.targetPackage(), createConstructor);
      JAPIFiles.writeJAPIFile(Path.of(config.targetSrcDir()), config.targetPackage(),
          analysedClass.getCanonicalType(), sb);
    }
  }

  private class Input {
    final AllFunctions allFunctions = new AllFunctions();
    final AllRecords allRecords = new AllRecords();

    private List<AnalysedFunction> functions() {
      return allFunctions.all();
    }

    private void analyseFunctions() throws IOException {
      File jsonDir = JSONFile.checkIsDirectory(config.generatedJSONDir());
      ObjectMapper objectMapper = new ObjectMapper();
      objectMapper.configure(JsonParser.Feature.ALLOW_COMMENTS, true);

      for (File json : Objects.requireNonNull(jsonDir.listFiles(
               (_, name) -> name.endsWith(".json") && name.startsWith("c_generated")))) {
        if (!json.isFile()) {
          System.err.printf("JSON file %s is not a regular file%n", json.getName());
          continue;
        }
        System.err.printf("%s process JSON %s\n", getClass().getName(), json);
        List<Item> items = objectMapper.readValue(json, new TypeReference<>() {});
        List<CFunction> functions = new ArrayList<>();
        for (var item : items) {
          if (item.fn() != null)
            functions.add(item.fn());
          var record = item.records();
          if (record != null) {
            allRecords.addRecords(record);
          }
        }

        for (var function : functions) {
          allFunctions.analyse(json.getName(), function);
        }
      }
    }
  }
}
