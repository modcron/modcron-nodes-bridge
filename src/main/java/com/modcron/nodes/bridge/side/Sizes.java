// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.bridge.side;

import java.util.Locale;

/** Sizes in words. */
public final class Sizes {
  private Sizes() {}

  /**
   * {@return bytes in MB (1 MB = 1,048,576 bytes), with one decimal where not whole: "24 MB",
   * "24.5 MB"}
   *
   * @param bytes the bytes
   */
  public static String mb(long bytes) {
    long tenths = Math.round(bytes * 10.0 / (1 << 20));
    if (tenths == 0 && bytes > 0) {
      return bytes + " bytes";
    }
    return (tenths % 10 == 0 ? Long.toString(tenths / 10)
        : String.format(Locale.ROOT, "%.1f", tenths / 10.0)) + " MB";
  }
}
