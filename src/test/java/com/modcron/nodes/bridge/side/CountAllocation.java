// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.bridge.side;

import java.io.ByteArrayOutputStream;
import java.lang.management.ManagementFactory;
import java.nio.charset.StandardCharsets;

/**
 * Counts a frame's JSON of records of texts alone, of the megabytes asked, and prints what the
 * count allocated on its thread, then the figure. Run in a Java of its own by a test, so that no
 * earlier work and no compiler's later rewriting hides what the count's own code allocates.
 */
final class CountAllocation {
  private CountAllocation() {}

  static byte[] textsOnly(int megabytes) {
    ByteArrayOutputStream out = new ByteArrayOutputStream(megabytes << 20);
    byte[] record = "{\"k\":\"v\",\"w\":\"x y\"},\n".getBytes(StandardCharsets.UTF_8);
    out.write('[');
    while (out.size() + record.length < (megabytes << 20) - 6) {
      out.writeBytes(record);
    }
    out.writeBytes("\"end\"]".getBytes(StandardCharsets.UTF_8));
    return out.toByteArray();
  }

  public static void main(String[] args) {
    byte[] json = textsOnly(Integer.parseInt(args[0]));
    // what is made once (the classes, the parser's factory and tables) is made before the measure
    JsonTree.ofFrame("[{\"k\":\"v\",\"w\":\"x y\"},\"end\"]".getBytes(StandardCharsets.UTF_8));
    var threads = (com.sun.management.ThreadMXBean) ManagementFactory.getThreadMXBean();
    long id = Thread.currentThread().threadId();
    long before = threads.getThreadAllocatedBytes(id);
    long figure = JsonTree.ofFrame(json);
    long allocated = threads.getThreadAllocatedBytes(id) - before;
    System.out.println(allocated + " " + figure + " " + json.length);
  }
}
