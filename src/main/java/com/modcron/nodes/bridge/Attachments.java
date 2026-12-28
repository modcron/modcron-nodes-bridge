// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.bridge;

import com.modcron.node.Attachment;
import com.modcron.node.MemoryLease;
import com.modcron.node.Message;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * Attachments put on messages: from working memory, as they are, never copied beside it, and under
 * names that keep each one.
 */
final class Attachments {
  private Attachments() {}

  /** How many new names the log line spells out. */
  private static final int SAID = 5;

  /**
   * The names to attach a list of attachments under.
   *
   * @param each the names, in the order of the attachments
   * @param changed what the node log says of the names that were changed, to follow the words that
   *     name the message; null when none was
   */
  record Names(List<String> each, String changed) {}

  /**
   * A message holds its attachments by name: putting a second one on it under the same name would
   * drop the first without a word. So a later one of a name is given a free name, {@code image
   * (2).png} for {@code image.png}. No new name is one of the names that arrived, so an attachment
   * that already has such a name keeps it.
   *
   * @param arrived the names of the attachments as they arrived, in order
   * @param onMessage the names the message has already; an arrived one of such a name replaces it,
   *     but no new name is one of them
   * @return the names, and what was changed
   */
  static Names names(List<String> arrived, Set<String> onMessage) {
    Set<String> taken = new HashSet<>(onMessage);
    taken.addAll(arrived);
    Set<String> used = new HashSet<>();
    // the next number to try for a name, so many of one name are not each counted from 2
    Map<String, Integer> next = new HashMap<>();
    List<String> each = new ArrayList<>(arrived.size());
    List<String> renamed = new ArrayList<>();
    String first = null;
    for (String name : arrived) {
      if (used.add(name)) {
        each.add(name);
        continue;
      }
      int n = next.getOrDefault(name, 2);
      String free = numbered(name, n);
      while (!taken.add(free)) {
        free = numbered(name, ++n);
      }
      next.put(name, n + 1);
      each.add(free);
      renamed.add("'" + free + "'");
      first = first == null ? name : first;
    }
    if (renamed.isEmpty()) {
      return new Names(each, null);
    }
    if (renamed.size() == 1) {
      return new Names(each, "had two attachments named '" + first + "': the second is kept as "
          + renamed.getFirst());
    }
    String listed = String.join(", ", renamed.subList(0, Math.min(SAID, renamed.size())));
    return new Names(each, "had several attachments with the same name: " + renamed.size()
        + " are kept under new names: " + listed
        + (renamed.size() > SAID ? " and others" : ""));
  }

  /** The name with the number before its last extension; a leading dot starts no extension. */
  private static String numbered(String name, int number) {
    int dot = name.lastIndexOf('.');
    int end = dot > 0 ? dot : name.length();
    return name.substring(0, end) + " (" + number + ")" + name.substring(end);
  }

  /**
   * {@return the message with these bytes attached from the lease they are counted in}: the array
   * is given up and the message is counted from then on. A host that counts no working memory
   * (none with a server) makes no such attachments: there the message takes the bytes itself.
   *
   * @param message the message
   * @param lease the lease the bytes are counted in
   * @param name the attachment's name
   * @param contentType its media type
   * @param bytes the bytes, given up
   */
  static Message attach(Message message, MemoryLease lease, String name, String contentType,
      byte[] bytes) {
    Attachment made;
    try {
      made = lease.attachment(name, contentType, bytes);
    } catch (UnsupportedOperationException e) {
      return message.withAttachment(name, contentType, bytes);
    }
    return message.withAttachment(made);
  }
}
