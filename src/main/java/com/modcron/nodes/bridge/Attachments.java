// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.bridge;

import com.modcron.node.Attachment;
import com.modcron.node.MemoryLease;
import com.modcron.node.Message;
import com.modcron.nodes.bridge.side.NameInWords;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * Attachments put on messages: from working memory, as they are, never copied beside it, and under
 * names a message can carry and that keep each one.
 */
final class Attachments {
  private Attachments() {}

  /** How many new names the log line spells out. */
  private static final int SAID = 5;

  /** The most UTF-8 bytes a name has. */
  private static final int LONGEST = 255;

  /** The longest last extension, dot included, that is kept when a name is cut. */
  private static final int LONGEST_EXTENSION = 16;

  /** The name of an attachment that has none left. */
  private static final String NAMELESS = "attachment";

  /**
   * The names to attach a list of attachments under.
   *
   * @param each the names, in the order of the attachments
   * @param changed what the node log says of the names that were changed, to follow the words that
   *     name the message; null when none was
   */
  record Names(List<String> each, String changed) {}

  /**
   * An attachment's name comes from the other side and may be one no message should carry. It is
   * cleaned, never refused: control characters are removed, a name with nothing left is {@code
   * attachment}, and one over 255 bytes of UTF-8 is cut.
   *
   * <p>A message holds its attachments by name: putting a second one on it under the same name would
   * drop the first without a word. So a later one of a name, as cleaned, is given a free name,
   * {@code image (2).png} for {@code image.png}. No new name is one of the names that arrived, so an
   * attachment that already has such a name keeps it.
   *
   * @param arrived the names of the attachments as they arrived, in order
   * @param onMessage the names the message has already; one that arrived with exactly such a name
   *     replaces it: it is the sender's version of that file. A name that only cleaning made equal to
   *     one of them gets a free name, so that nothing is lost without being asked for. No new name is
   *     one of them
   * @return the names, and what was changed
   */
  static Names names(List<String> arrived, Set<String> onMessage) {
    List<String> cleaned = arrived.stream().map(Attachments::clean).toList();
    Set<String> taken = new HashSet<>(onMessage);
    taken.addAll(cleaned);
    Set<String> used = new HashSet<>();
    // the next number to try for a name, so many of one name are not each counted from 2
    Map<String, Integer> next = new HashMap<>();
    List<String> each = new ArrayList<>(arrived.size());
    List<String> renamed = new ArrayList<>();
    List<String> recast = new ArrayList<>();
    String first = null;
    for (int i = 0; i < cleaned.size(); i++) {
      String name = cleaned.get(i);
      String kept = name;
      boolean recasts = !name.equals(arrived.get(i));
      boolean wouldReplace = recasts && onMessage.contains(name);
      if (wouldReplace || !used.add(name)) {
        int n = next.getOrDefault(name, 2);
        kept = numbered(name, n);
        while (!taken.add(kept)) {
          kept = numbered(name, ++n);
        }
        next.put(name, n + 1);
        // the line for the cleaned name already says what became of one that would have replaced
        if (!wouldReplace) {
          renamed.add(NameInWords.of(kept));
          first = first == null ? name : first;
        }
      }
      each.add(kept);
      if (recasts) {
        recast.add(NameInWords.of(arrived.get(i)) + " is kept as " + NameInWords.of(kept));
      }
    }
    String unfit = null;
    if (recast.size() == 1) {
      unfit = "had an attachment name that cannot be used as it is: " + recast.getFirst();
    } else if (!recast.isEmpty()) {
      unfit = "had " + recast.size() + " attachment names that cannot be used as they are: "
          + listed(recast);
    }
    String same = null;
    if (renamed.size() == 1) {
      same = "had two attachments named " + NameInWords.of(first) + ": the second is kept as "
          + renamed.getFirst();
    } else if (!renamed.isEmpty()) {
      same = "had several attachments with the same name: " + renamed.size()
          + " are kept under new names: " + listed(renamed);
    }
    if (unfit == null) {
      return new Names(each, same);
    }
    return new Names(each, same == null ? unfit : unfit + "; and " + same);
  }

  private static String listed(List<String> all) {
    return String.join(", ", all.subList(0, Math.min(SAID, all.size())))
        + (all.size() > SAID ? " and others" : "");
  }

  /**
   * The name without its control characters (Unicode category Cc), not empty, and at most 255
   * bytes. A cut keeps a short last extension. Every other character stays, {@code /} too, and so
   * do U+2028 and U+2029, which are no control characters.
   */
  private static String clean(String name) {
    StringBuilder left = new StringBuilder(name.length());
    name.codePoints().filter(c -> !Character.isISOControl(c)).forEach(left::appendCodePoint);
    if (left.isEmpty()) {
      return NAMELESS;
    }
    String printable = left.toString();
    if (bytes(printable) <= LONGEST) {
      return printable;
    }
    int end = extensionStart(printable);
    String extension = printable.substring(end);
    if (bytes(extension) > LONGEST_EXTENSION) {
      return start(printable, LONGEST);
    }
    return start(printable.substring(0, end), LONGEST - bytes(extension)) + extension;
  }

  /**
   * The name with the number before its last extension, at most 255 bytes: what is before the
   * number is cut to make room. An extension too long to be kept by a cut is cut with the rest.
   */
  private static String numbered(String name, int number) {
    String mark = " (" + number + ")";
    int end = extensionStart(name);
    if (bytes(name) + bytes(mark) > LONGEST && bytes(name.substring(end)) > LONGEST_EXTENSION) {
      end = name.length();
    }
    String extension = name.substring(end);
    return start(name.substring(0, end), LONGEST - bytes(mark) - bytes(extension)) + mark
        + extension;
  }

  /** Where the last extension starts, or the end; a leading dot starts no extension. */
  private static int extensionStart(String name) {
    int dot = name.lastIndexOf('.');
    return dot > 0 ? dot : name.length();
  }

  /** As much of the text as fits this many bytes of UTF-8, never part of a code point. */
  private static String start(String text, int most) {
    int end = 0;
    int size = 0;
    while (end < text.length()) {
      int c = text.codePointAt(end);
      size += bytes(c);
      if (size > most) {
        break;
      }
      end += Character.charCount(c);
    }
    return text.substring(0, end);
  }

  private static int bytes(String text) {
    return text.codePoints().map(Attachments::bytes).sum();
  }

  private static int bytes(int codePoint) {
    return codePoint < 0x80 ? 1 : codePoint < 0x800 ? 2 : codePoint < 0x10000 ? 3 : 4;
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
