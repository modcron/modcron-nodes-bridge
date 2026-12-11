// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.bridge.side;

import java.io.BufferedWriter;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.channels.FileChannel;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.UUID;

/**
 * Message ids with a short word each, kept for a while on disk: the ids this side took (and what it
 * answered), or when this side first sent a message. One line per id, appended and forced to disk
 * before {@link #put} returns; rewritten without the old lines when it has grown.
 */
final class IdBook {
  /** What is kept for one id. */
  record Entry(Instant at, String word) {}

  private final Path file;
  private final Duration keep;
  private final Clock clock;
  private final Map<UUID, Entry> entries = new LinkedHashMap<>();
  private FileChannel channel;
  private BufferedWriter writer;
  private long lines;

  private IdBook(Path file, Duration keep, Clock clock) {
    this.file = file;
    this.keep = keep;
    this.clock = clock;
  }

  /**
   * Reads a book back, or starts one.
   *
   * @param file its file
   * @param keep how long an id is kept
   * @param clock the time
   * @return the book
   */
  static IdBook open(Path file, Duration keep, Clock clock) {
    IdBook book = new IdBook(file, keep, clock);
    book.load();
    return book;
  }

  private void load() {
    try {
      Files.createDirectories(file.getParent());
      if (Files.exists(file)) {
        Instant oldest = clock.instant().minus(keep);
        for (String line : Files.readAllLines(file, StandardCharsets.UTF_8)) {
          Entry entry = parse(line);
          if (entry != null && entry.at().isAfter(oldest)) {
            entries.put(UUID.fromString(line.substring(0, 36)), entry);
          }
        }
      }
      rewrite();
    } catch (IOException e) {
      throw new UncheckedIOException("cannot read " + file.getFileName(), e);
    }
  }

  private static Entry parse(String line) {
    // <uuid> <epoch millis> <word>; a torn last line is skipped
    String[] parts = line.split(" ", 3);
    if (parts.length < 3 || parts[0].length() != 36) {
      return null;
    }
    try {
      UUID.fromString(parts[0]);
      return new Entry(Instant.ofEpochMilli(Long.parseLong(parts[1])), parts[2]);
    } catch (IllegalArgumentException e) {
      return null;
    }
  }

  /**
   * {@return what is kept for an id, or null}
   *
   * @param id the id
   */
  synchronized Entry get(UUID id) {
    Entry entry = entries.get(id);
    if (entry != null && entry.at().isBefore(clock.instant().minus(keep))) {
      return null;
    }
    return entry;
  }

  /**
   * Keeps a word for an id, on disk before it returns.
   *
   * @param id the id
   * @param word one line of words
   */
  synchronized void put(UUID id, String word) {
    String oneLine = word.replace('\n', ' ').replace('\r', ' ');
    Entry entry = new Entry(clock.instant(), oneLine);
    entries.put(id, entry);
    try {
      writer.write(id + " " + entry.at().toEpochMilli() + " " + oneLine + "\n");
      writer.flush();
      channel.force(false);
      lines++;
      if (lines > 1024 && lines > 2L * entries.size()) {
        prune();
        rewrite();
      }
    } catch (IOException e) {
      throw new UncheckedIOException("cannot write " + file.getFileName(), e);
    }
  }

  /** {@return how many ids are kept} */
  synchronized int size() {
    return entries.size();
  }

  private void prune() {
    Instant oldest = clock.instant().minus(keep);
    entries.values().removeIf(e -> !e.at().isAfter(oldest));
  }

  private void rewrite() throws IOException {
    close();
    Path next = file.resolveSibling(file.getFileName() + ".new");
    StringBuilder text = new StringBuilder();
    for (Map.Entry<UUID, Entry> e : entries.entrySet()) {
      text.append(e.getKey()).append(' ').append(e.getValue().at().toEpochMilli()).append(' ')
          .append(e.getValue().word()).append('\n');
    }
    try (FileChannel out = FileChannel.open(next, StandardOpenOption.CREATE, StandardOpenOption.WRITE,
        StandardOpenOption.TRUNCATE_EXISTING)) {
      out.write(StandardCharsets.UTF_8.encode(text.toString()));
      out.force(true);
    }
    Files.move(next, file, StandardCopyOption.REPLACE_EXISTING, StandardCopyOption.ATOMIC_MOVE);
    channel = FileChannel.open(file, StandardOpenOption.WRITE, StandardOpenOption.APPEND);
    writer = new BufferedWriter(java.nio.channels.Channels.newWriter(channel, StandardCharsets.UTF_8));
    lines = entries.size();
  }

  /** Closes the file; the book can be opened again from it. */
  synchronized void close() {
    try {
      if (writer != null) {
        writer.close();
      }
    } catch (IOException e) {
      throw new UncheckedIOException("cannot close " + file.getFileName(), e);
    } finally {
      writer = null;
      channel = null;
    }
  }
}
