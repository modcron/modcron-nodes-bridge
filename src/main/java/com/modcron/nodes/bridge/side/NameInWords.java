// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.bridge.side;

/**
 * A name from elsewhere, as a log line or words sent back show it: quoted, on one line and short.
 */
public final class NameInWords {
  private NameInWords() {}

  /** The most characters shown between the quotes. */
  private static final int LONGEST = 80;

  private static final String LEFT_OUT = "…";

  /**
   * {@return the name in quotes, its control characters written out, such as {@code \n}; a long one
   * has its middle left out}
   *
   * @param name the name
   */
  public static String of(String name) {
    StringBuilder whole = new StringBuilder();
    int length = 0;
    for (int i = 0; i < name.length() && length <= LONGEST; ) {
      int c = name.codePointAt(i);
      String shown = shown(c);
      whole.append(shown);
      length += shown.codePointCount(0, shown.length());
      i += Character.charCount(c);
    }
    if (length <= LONGEST) {
      return "'" + whole + "'";
    }
    int room = LONGEST - LEFT_OUT.length();
    StringBuilder head = new StringBuilder();
    int used = 0;
    for (int i = 0; i < name.length(); ) {
      int c = name.codePointAt(i);
      String shown = shown(c);
      used += shown.codePointCount(0, shown.length());
      if (used > room - room / 2) {
        break;
      }
      head.append(shown);
      i += Character.charCount(c);
    }
    StringBuilder tail = new StringBuilder();
    used = 0;
    for (int i = name.length(); i > 0; ) {
      int c = name.codePointBefore(i);
      String shown = shown(c);
      used += shown.codePointCount(0, shown.length());
      if (used > room / 2) {
        break;
      }
      tail.insert(0, shown);
      i -= Character.charCount(c);
    }
    return "'" + head + LEFT_OUT + tail + "'";
  }

  /**
   * One character as it is shown. U+2028 and U+2029 are no control characters and may stay in a
   * name, but some log viewers split a line at them: they are written out too.
   */
  private static String shown(int c) {
    return switch (c) {
      case '\n' -> "\\n";
      case '\r' -> "\\r";
      case '\t' -> "\\t";
      default -> Character.isISOControl(c) || c == 0x2028 || c == 0x2029
          ? String.format("\\u%04x", c)
          : Character.toString(c);
    };
  }
}
