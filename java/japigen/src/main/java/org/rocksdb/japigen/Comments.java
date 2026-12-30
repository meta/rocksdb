package org.rocksdb.japigen;

import java.util.List;
import org.apache.commons.text.StringEscapeUtils;

public class Comments {
  public static void format(StringBuilder sb, String summary, List<List<String>> lines) {
    sb.append("/**\n").append(" * ").append(summary).append("\n");
    int count = lines == null ? 0 : lines.stream().mapToInt(List::size).sum();
    if (count > 0) {
      for (List<String> block : lines) {
        if (!block.isEmpty()) {
          sb.append(" *\n");
        }
        for (String text : block) {
          // expect text to come with its own spacing
          sb.append(" *").append(StringEscapeUtils.escapeHtml4(text)).append("\n");
        }
      }
    }
    sb.append(" */\n");
  }
}
