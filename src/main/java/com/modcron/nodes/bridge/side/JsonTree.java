// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.bridge.side;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.InputStreamReader;
import java.io.Reader;
import java.nio.charset.Charset;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.HashSet;
import java.util.Objects;
import java.util.Set;
import tools.jackson.core.JsonParser;
import tools.jackson.core.JsonToken;
import tools.jackson.core.StreamReadConstraints;
import tools.jackson.core.base.ParserBase;
import tools.jackson.core.json.JsonFactory;
import tools.jackson.databind.json.JsonMapper;

/**
 * The working memory the value read from a JSON text needs, counted before it is read: a streaming
 * read of the text that keeps nothing but a few counters, so what it allocates does not grow with
 * the text (the field names kept apart to count each once are the one exception, and are capped).
 *
 * <p>The plugin's own copy of the Node API's {@code MemoryEstimate.jsonTree} (and the standard
 * plugin's {@code Json.treeEstimate}), so it runs on every server the plugin runs on. It gives the
 * same figures, held to the same table of fixtures ({@code json-tree-fixtures.txt}); when the
 * plugin's Node API minimum has the estimate, this class goes. {@link #ofFrame} is the plugin's
 * own: a frame's JSON part as the frame reader is given it.
 *
 * <p>Sizes are as a class histogram gives them (JDK 27, compressed pointers).
 */
final class JsonTree {
  private JsonTree() {}

  /** The deepest nesting counted; deeper, the count stops there (the parse would be refused). */
  static final int MAX_NESTING_DEPTH = 200;

  /** The lists and objects of a value in the node's own copy and each copy the engine makes. */
  static final int COPIES = 3;

  /** Field names kept apart to count each once; beyond this many, every name is counted. */
  static final int DISTINCT_NAMES = 10_000;

  /** The characters of the names kept apart, at most. */
  static final int NAME_CHARS = 64 * 1024;

  /**
   * What a byte of a frame counts when the count cannot read it to its end (a nesting deeper than
   * it counts, an encoding it does not know) while the frame reader may still read it: more than
   * any shape of JSON was seen to take (nested single-item lists, about 144 a character).
   */
  static final long UNREAD_PER_BYTE = 160;

  private static final JsonMapper MAPPER =
      JsonMapper.builder(
              JsonFactory.builder()
                  .streamReadConstraints(
                      StreamReadConstraints.builder().maxNestingDepth(MAX_NESTING_DEPTH).build())
                  .build())
          .build();

  static long estimate(CharSequence json) {
    Objects.requireNonNull(json, "json");
    return count(new CharSequenceReader(json), new InMemory(json)).figure();
  }

  static long estimate(byte[] json, Charset charset) {
    Objects.requireNonNull(json, "json");
    Objects.requireNonNull(charset, "charset");
    return count(json, 0, charset).figure();
  }

  /**
   * The estimate of a frame's JSON part, read as the frame reader reads the same bytes: in the
   * encoding it finds in them (UTF-8, or UTF-16 or UTF-32 by a byte order mark or the zeros of the
   * first characters), a UTF-8 byte order mark left out. A part the count cannot read to the end of
   * its first value counts {@link #UNREAD_PER_BYTE} a byte at the least, so a text the reader
   * takes is never counted small because the count stopped early.
   *
   * @param json the JSON part, as it arrived
   * @return the bytes of working memory its value needs
   */
  static long ofFrame(byte[] json) {
    Objects.requireNonNull(json, "json");
    int from = 0;
    Charset charset = StandardCharsets.UTF_8;
    int b0 = at(json, 0);
    int b1 = at(json, 1);
    int b2 = at(json, 2);
    int b3 = at(json, 3);
    if (b0 == 0xEF && b1 == 0xBB && b2 == 0xBF) {
      from = 3;
    } else if ((b0 == 0 && b1 == 0 && b2 == 0xFE && b3 == 0xFF)
        || (b0 == 0xFF && b1 == 0xFE && b2 == 0 && b3 == 0)) {
      charset = Charset.forName("UTF-32"); // its mark read and left out
    } else if (b0 == 0 && b1 == 0 && b2 == 0 && b3 > 0) {
      charset = Charset.forName("UTF-32BE");
    } else if (b0 > 0 && b1 == 0 && b2 == 0 && b3 == 0) {
      charset = Charset.forName("UTF-32LE");
    } else if ((b0 == 0xFE && b1 == 0xFF) || (b0 == 0xFF && b1 == 0xFE)) {
      charset = StandardCharsets.UTF_16; // its mark read and left out
    } else if (b0 == 0 && b1 > 0) {
      charset = StandardCharsets.UTF_16BE;
    } else if (b0 > 0 && b1 == 0) {
      charset = StandardCharsets.UTF_16LE;
    }
    Count c = count(json, from, charset);
    return c.whole() ? c.figure() : Math.max(c.figure(), UNREAD_PER_BYTE * json.length + 64);
  }

  private static int at(byte[] json, int i) {
    return i < json.length ? json[i] & 0xFF : -1;
  }

  private static Count count(byte[] json, int from, Charset charset) {
    // two decodings of the same bytes, a piece at a time: one for the parser, one for the scan
    // of the texts' characters, which only ever moves forward
    return count(
        new InputStreamReader(new ByteArrayInputStream(json, from, json.length - from), charset),
        new Forward(
            new InputStreamReader(
                new ByteArrayInputStream(json, from, json.length - from), charset)));
  }

  /** Where the characters of the texts are read from, from a place on, never back. */
  private interface Source {
    /**
     * What the text between a value's opening quote ({@code from}) and the next token ({@code to},
     * or {@link Long#MAX_VALUE} for the end) takes: at most the characters there, two bytes each
     * if any is past Latin-1.
     */
    long textBytes(long from, long to);

    /**
     * What the text from a value's opening quote ({@code from}) to the next token takes, as {@link
     * #textBytes} with that token's place: the text's characters, its closing quote and what
     * stands between it and the next token (spaces, line ends, a comma). Asked once the parser
     * has read the next token, so what follows the text is well formed and it is found here,
     * without asking the parser where it is.
     */
    long textBytesToNextToken(long from);
  }

  /** Whether a character may stand between a text value and the token that follows it. */
  private static boolean between(char c) {
    return c == ' ' || c == '\n' || c == '\r' || c == '\t' || c == ',';
  }

  /** The text is there to read, whole. */
  private record InMemory(CharSequence source) implements Source {
    @Override
    public long textBytes(long from, long to) {
      int a = (int) Math.max(0, from + 1);
      int b = (int) Math.min(source.length(), Math.max(a, to));
      boolean wide = false;
      for (int i = a; i < b && !wide; i++) {
        wide = source.charAt(i) > 0xFF;
      }
      return wide ? 2L * (b - a) : (b - a);
    }

    @Override
    public long textBytesToNextToken(long from) {
      int b = (int) Math.max(0, from + 1);
      boolean escaped = false;
      boolean closed = false;
      for (; b < source.length(); b++) {
        char c = source.charAt(b);
        if (closed) {
          if (!between(c)) {
            break;
          }
        } else if (escaped) {
          escaped = false;
        } else if (c == '\\') {
          escaped = true;
        } else if (c == '"') {
          closed = true;
        }
      }
      return textBytes(from, b);
    }
  }

  /** A decoding read a piece at a time, kept forward only: what was read is gone. */
  private static final class Forward implements Source {
    private final Reader in;
    private final char[] piece = new char[4096];
    private int at;
    private int limit;
    private long position; // the characters before piece[at]
    private boolean ended;

    Forward(Reader in) {
      this.in = in;
    }

    private boolean fill() {
      while (at >= limit) {
        if (ended) {
          return false;
        }
        try {
          int n = in.read(piece, 0, piece.length);
          if (n < 0) {
            ended = true;
          }
          at = 0;
          limit = Math.max(n, 0);
        } catch (IOException e) {
          ended = true; // the parser fails on the same bytes in its own way
        }
      }
      return true;
    }

    @Override
    public long textBytes(long from, long to) {
      long a = Math.max(position, from + 1);
      long b = Math.max(a, to);
      while (position < a && fill()) {
        int skip = (int) Math.min(a - position, limit - at);
        at += skip;
        position += skip;
      }
      long chars = 0;
      boolean wide = false;
      while (position < b && fill()) {
        int n = (int) Math.min(b - position, limit - at);
        for (int i = at; i < at + n && !wide; i++) {
          wide = piece[i] > 0xFF;
        }
        at += n;
        position += n;
        chars += n;
      }
      return wide ? 2 * chars : chars;
    }

    @Override
    public long textBytesToNextToken(long from) {
      long a = Math.max(position, from + 1);
      while (position < a && fill()) {
        int skip = (int) Math.min(a - position, limit - at);
        at += skip;
        position += skip;
      }
      long chars = 0;
      boolean wide = false;
      boolean escaped = false;
      boolean closed = false;
      for (; fill(); at++, position++, chars++) {
        char c = piece[at];
        if (closed) {
          if (!between(c)) {
            break;
          }
        } else if (escaped) {
          escaped = false;
        } else if (c == '\\') {
          escaped = true;
        } else if (c == '"') {
          closed = true;
        }
        wide |= c > 0xFF;
      }
      return wide ? 2 * chars : chars;
    }
  }

  /** A read of the characters, with nothing copied. */
  private static final class CharSequenceReader extends Reader {
    private final CharSequence source;
    private int next;

    CharSequenceReader(CharSequence source) {
      this.source = source;
    }

    @Override
    public int read(char[] into, int off, int len) {
      int n = Math.min(len, source.length() - next);
      if (n <= 0) {
        return len == 0 ? 0 : -1;
      }
      for (int i = 0; i < n; i++) {
        into[off + i] = source.charAt(next + i);
      }
      next += n;
      return n;
    }

    @Override
    public void close() {}
  }

  /**
   * A count: the figure, and whether the read got past the end of the text's first value (else it
   * stopped where the parse failed, and counted that much).
   */
  private record Count(long figure, boolean whole) {}

  /**
   * {@return where the parser's current token, a value, starts} The parser of a reader says it
   * without making a location for it; a location costs memory for every text of a large message.
   */
  private static long tokenAt(JsonParser p) {
    return p instanceof ParserBase base
        ? base.getTokenCharacterOffset() - 1
        : p.currentTokenLocation().getCharOffset();
  }

  private static Count count(Reader reader, Source source) {
    Containers c = new Containers();
    long values = 64;
    Set<String> names = new HashSet<>();
    long nameChars = 0;
    long stringAt = -1; // a text value's opening quote, its end not yet known
    boolean whole = false;
    try (JsonParser p = MAPPER.createParser(reader)) {
      for (JsonToken t; (t = p.nextToken()) != null; ) {
        if (stringAt >= 0) {
          values += text(source.textBytesToNextToken(stringAt));
          stringAt = -1;
        }
        switch (t) {
          case START_OBJECT -> c.open(true);
          case START_ARRAY -> c.open(false);
          case END_OBJECT, END_ARRAY -> c.close();
          case PROPERTY_NAME -> {
            String n = p.currentName();
            // names are held once each by the parser's table of names: counted once while few
            // and short (so the set kept to tell them apart stays small); past that, every time
            boolean room = names.size() < DISTINCT_NAMES && nameChars + n.length() <= NAME_CHARS;
            boolean first = room ? names.add(n) : !names.contains(n);
            if (first) {
              values += text(wide(n) ? 2L * n.length() : n.length());
              if (room) {
                nameChars += n.length();
              }
            }
          }
          case VALUE_STRING -> {
            // counted from the source between its quote and the next token, never read into a
            // string here: the parser skips a text not asked for, so a long one is not copied
            // (its escapes count as written, at least what they become)
            c.item();
            values += 16;
            stringAt = tokenAt(p);
          }
          case VALUE_NUMBER_INT -> {
            c.item();
            values +=
                switch (p.getNumberType()) {
                  case INT -> 16;
                  case LONG -> 24;
                  default -> 16 + 40 + 16 + p.getString().length() / 2; // BigInteger and its ints
                };
          }
          case VALUE_NUMBER_FLOAT -> {
            c.item();
            values += 24; // a double (the mapper reads no BigDecimal)
          }
          default -> c.item(); // true, false, null: one shared node each
        }
        whole |= c.depth == 0;
      }
      if (stringAt >= 0) {
        values += text(source.textBytes(stringAt, Long.MAX_VALUE));
      }
    } catch (RuntimeException notJson) {
      // counted so far; the parse that follows fails in its own words
    }
    return new Count(COPIES * c.bytes + values, whole);
  }

  private static boolean wide(String s) {
    for (int i = 0, n = s.length(); i < n; i++) {
      if (s.charAt(i) > 0xFF) {
        return true;
      }
    }
    return false;
  }

  /** A text node's string: the node, the string and its bytes, rounded up to eight. */
  private static long text(long bytes) {
    return 24 + 16 + (bytes + 7) / 8 * 8;
  }

  /**
   * The lists and objects of one copy of a value: an object node with its map (16 + 56), the map's
   * table once it has an entry (16 and 4 a place, from 16 places, doubled past three quarters
   * full), an entry a field (32), and 16 for the view a node's deepCopy makes; a list node with
   * its list (16 + 24) and the list's array once it has an item (16 and 4 a place, from 10 places,
   * half as large again when full).
   */
  private static final class Containers {
    long bytes;
    private long[] counts = new long[16];
    private boolean[] objects = new boolean[16];
    int depth;

    void open(boolean object) {
      item();
      bytes += object ? 16 + 56 + 16 : 16 + 24;
      if (depth == counts.length) {
        counts = Arrays.copyOf(counts, depth * 2);
        objects = Arrays.copyOf(objects, depth * 2);
      }
      counts[depth] = 0;
      objects[depth++] = object;
    }

    void item() {
      if (depth > 0) {
        counts[depth - 1]++;
      }
    }

    void close() {
      long n = counts[--depth];
      if (n == 0) {
        return;
      }
      if (objects[depth]) {
        long table = 16;
        while (n > table * 3 / 4) {
          table *= 2;
        }
        bytes += 16 + 4 * table + 32 * n;
      } else {
        long places = 10;
        while (places < n) {
          places += places >> 1;
        }
        bytes += (16 + 4 * places + 7) / 8 * 8;
      }
    }
  }
}
