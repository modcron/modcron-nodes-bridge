// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.bridge.side;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;

import com.modcron.bridge.protocol.Frame;
import com.modcron.bridge.protocol.FrameCodec;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.lang.management.ManagementFactory;
import java.nio.charset.Charset;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;
import tools.jackson.databind.JsonNode;

/**
 * The plugin's copy of the JSON tree estimate gives the figures of the fixture table, the same file
 * the Node API and the standard plugin are held to, byte for byte; and a frame's JSON part is
 * counted from the bytes the frame reader reads, never small for one it takes.
 */
class JsonTreeTest {
  static final List<JsonTreeFixtures.Fixture> FIXTURES = fixtures();

  static List<JsonTreeFixtures.Fixture> fixtures() {
    try {
      return JsonTreeFixtures.read();
    } catch (IOException e) {
      throw new IllegalStateException(e);
    }
  }

  @Test
  void textGivesTheFigureOfEveryFixture() {
    assertThat(FIXTURES).hasSizeGreaterThan(40);
    for (JsonTreeFixtures.Fixture f : FIXTURES) {
      assertThat(JsonTree.estimate(f.text())).as(f.name()).isEqualTo(f.figure());
      assertThat(JsonTree.estimate(java.nio.CharBuffer.wrap(f.text()))).as(f.name())
          .isEqualTo(f.figure());
    }
  }

  @Test
  void bytesGiveTheFigureOfTheTextInUtf8Utf16AndLatin1() {
    List<Charset> unicode = List.of(StandardCharsets.UTF_8, StandardCharsets.UTF_16,
        StandardCharsets.UTF_16BE, StandardCharsets.UTF_16LE);
    int latin1 = 0;
    for (JsonTreeFixtures.Fixture f : FIXTURES) {
      for (Charset cs : unicode) {
        assertThat(JsonTree.estimate(f.text().getBytes(cs), cs)).as(f.name() + " " + cs)
            .isEqualTo(f.figure());
      }
      if (StandardCharsets.ISO_8859_1.newEncoder().canEncode(f.text())) {
        latin1++;
        assertThat(JsonTree.estimate(f.text().getBytes(StandardCharsets.ISO_8859_1),
            StandardCharsets.ISO_8859_1)).as(f.name() + " latin-1").isEqualTo(f.figure());
      }
    }
    assertThat(latin1).isGreaterThan(30);
  }

  /**
   * A frame's part in UTF-8, as every library writes it, counts what the table says; where the
   * count cannot read the text to the end of its value (not JSON, nesting past what it counts, no
   * value at all) it counts more, never less.
   */
  @Test
  void aFramesUtf8PartGivesTheFigureOfEveryFixtureItReadsToTheEnd() {
    int same = 0;
    for (JsonTreeFixtures.Fixture f : FIXTURES) {
      long got = JsonTree.ofFrame(f.text().getBytes(StandardCharsets.UTF_8));
      assertThat(got).as(f.name()).isGreaterThanOrEqualTo(f.figure());
      if (!f.name().startsWith("not-json") && !f.name().equals("deep-201")
          && !f.name().equals("whitespace-only")) {
        same++;
        assertThat(got).as(f.name()).isEqualTo(f.figure());
      }
    }
    assertThat(same).isGreaterThan(35);
  }

  /** A text longer than the decoder's piece: the pieces must not change a figure. */
  @Test
  void aTextOverManyPiecesGivesTheSameFigureAsText() {
    StringBuilder b = new StringBuilder("[");
    for (int i = 0; i < 3000; i++) {
      b.append(i == 0 ? "" : ",").append("\"").append("é€x".repeat(i % 7)).append(i).append("\"");
    }
    String text = b.append("]").toString();
    long figure = JsonTree.estimate(text);
    assertThat(figure).isGreaterThan(100_000);
    assertThat(JsonTree.ofFrame(text.getBytes(StandardCharsets.UTF_8))).isEqualTo(figure);
    assertThat(JsonTree.ofFrame(text.getBytes(StandardCharsets.UTF_16LE))).isEqualTo(figure);
  }

  /**
   * The estimate sees the bytes the frame reader reads, with the frame reader's mapper: a part
   * with what the reader passes over first (a byte order mark, white space) or in another
   * encoding it finds by itself (UTF-16, UTF-32) is counted as large as the plain part, never as
   * the few bytes a count that stopped at the first character would give.
   */
  @Test
  void aPartTheReaderTakesIsNeverCountedSmallForWhatComesFirst() throws IOException {
    byte[] plain = msgOfSmallRecords(20_000);
    long figure = JsonTree.ofFrame(plain);
    assertThat(figure).isGreaterThan(20L * plain.length);
    List<String> taken = new ArrayList<>();
    for (Map.Entry<String, byte[]> v : variants(plain).entrySet()) {
      if (reads(v.getValue())) {
        taken.add(v.getKey());
        assertThat(JsonTree.ofFrame(v.getValue())).as(v.getKey()).isGreaterThanOrEqualTo(figure);
      }
    }
    assertThat(taken).contains("white space", "UTF-8 mark", "UTF-16BE", "UTF-16LE");
  }

  /**
   * The count finds the encoding by itself, as the frame reader does (a byte order mark, or the
   * zeros of the first characters), and leaves a mark out: in every encoding it reads the part to
   * its end and gives the very figure of the plain part, not the larger one of a part it cannot
   * read.
   */
  @Test
  void aPartInAnotherEncodingOrWithAMarkGivesTheFigureOfThePlainPart() throws IOException {
    byte[] plain = msgOfSmallRecords(20_000);
    long figure = JsonTree.ofFrame(plain);
    assertThat(figure).as("read to its end, not the floor")
        .isLessThan(JsonTree.UNREAD_PER_BYTE * plain.length);
    String text = new String(plain, StandardCharsets.UTF_8);
    Map<String, byte[]> all = variants(plain);
    all.put("UTF-16LE mark", ("\uFEFF" + text).getBytes(StandardCharsets.UTF_16LE));
    all.put("UTF-32BE mark", ("\uFEFF" + text).getBytes(Charset.forName("UTF-32BE")));
    for (Map.Entry<String, byte[]> v : all.entrySet()) {
      assertThat(JsonTree.ofFrame(v.getValue())).as(v.getKey()).isEqualTo(figure);
    }
  }

  /** Nested deeper than the count goes, but within what the frame reader reads: counted large. */
  @Test
  void aPartNestedDeeperThanTheCountIsNotCountedSmall() {
    int depth = JsonTree.MAX_NESTING_DEPTH + 50;
    String text = "[".repeat(depth) + "1" + "]".repeat(depth);
    byte[] json = ("{\"k\":\"x\",\"deep\":" + text + "}").getBytes(StandardCharsets.UTF_8);
    assertThat(JsonTree.ofFrame(json)).isGreaterThanOrEqualTo(JsonTree.UNREAD_PER_BYTE * json.length);
  }

  /** A part that is not JSON costs the count little and is left to the reader to refuse. */
  @Test
  void notJsonIsCountedWithoutFailing() {
    assertThatCode(() -> JsonTree.ofFrame(new byte[0])).doesNotThrowAnyException();
    assertThatCode(() -> JsonTree.ofFrame(new byte[] {(byte) 0xFF})).doesNotThrowAnyException();
    assertThatCode(() -> JsonTree.ofFrame("{\"k\":".getBytes(StandardCharsets.UTF_8)))
        .doesNotThrowAnyException();
  }

  /**
   * One text of twenty million characters among small values: the count allocates nothing the size
   * of it (a copy would be 20 MB at the least).
   */
  @Test
  void aTextOfTwentyMillionCharactersIsNeverCopied() {
    byte[] json = ("[{\"v\":\"" + "abcdefgh".repeat(2_500_000) + "\"},1,\"x\"]")
        .getBytes(StandardCharsets.UTF_8);
    long[] figure = new long[1];
    long allocated = allocatedBy(() -> figure[0] = JsonTree.ofFrame(json));
    assertThat(figure[0]).isBetween(20_000_000L, 20_100_000L); // the text once, its Latin-1 bytes
    assertThat(allocated).as("allocated bytes").isLessThan(1_000_000);
  }

  /**
   * Sixteen megabytes of small records: counted as the tree they make (over 40 bytes a byte), with
   * nothing built. What the count allocates is short-lived and well under the bytes themselves.
   */
  @Test
  void sixteenMegabytesOfSmallRecordsAreCountedWithNothingBuilt() {
    ByteArrayOutputStream out = new ByteArrayOutputStream(16 << 20);
    byte[] record = "{\"i\":1,\"v\":\"ab\"},".getBytes(StandardCharsets.UTF_8);
    out.write('[');
    while (out.size() + record.length < (16 << 20) - 2) {
      out.writeBytes(record);
    }
    out.writeBytes("1]".getBytes(StandardCharsets.UTF_8));
    byte[] json = out.toByteArray();
    long[] figure = new long[1];
    long allocated = allocatedBy(() -> figure[0] = JsonTree.ofFrame(json));
    assertThat(figure[0]).as("16 MB of small records").isGreaterThan(40L * json.length);
    assertThat(allocated).as("allocated bytes").isLessThan(4L * json.length);
  }

  /**
   * Texts whose closing quote is hard to find (an escaped back slash just before it, an escaped
   * quote, a quote written as a code), followed by names, values and ends with spaces, tabs, line
   * ends and a comma between, at the very end, and cut off inside a text: each gives the figure
   * 0.7.0 gave, in text and in a frame's bytes, in UTF-8 with and without a mark and in UTF-16.
   */
  @Test
  void textsWithEscapesAndSpacesBetweenGiveTheFiguresOfBefore() {
    Map<String, long[]> figures = new java.util.LinkedHashMap<>();
    figures.put("{\"a\":\"x\\\"y\",\"b\":\"z\"}", figure(984));
    figures.put("[\"\\\\\" , \"q\"]", figure(480));
    figures.put("[\"a\\\\\",1]", figure(432));
    figures.put("[\"\\\\\\\"\",\"b\"]", figure(480));
    figures.put("[{\"k\":\"\\u0022\"},\"\\/\",\"\\\\\\\"\"]", figure(1192));
    figures.put("{\"a\" : \"v\" ,\n\t\"b\":\"w\"\r\n}", figure(984));
    figures.put("[\"a\",\"b\" , \"c\"\n]", figure(544));
    figures.put("[\"\u00e9\", \"\u4e2d\" ,\"x\"]", figure(544));
    figures.put("{\"a\":\"x\"}  {\"b\":\"y\"}", figure(1488));
    figures.put("\"top\"", figure(128));
    figures.put("\"top\"  ", figure(128));
    figures.put("[\"a\"" + " ".repeat(40) + ",\"b\"]", figure(520));
    figures.put("[\"a\"" + "\t".repeat(40) + ",\"b\"]", figure(520));
    figures.put("[\"a\"" + "\n".repeat(40) + ",\"b\"]", figure(520));
    figures.put("[\"a\"" + "\r".repeat(40) + ",\"b\"]", figure(520));
    figures.put("[\"a\"," + " ".repeat(40) + "\"b\"]", figure(520));
    figures.put("{\"a\":\"v\"" + " ".repeat(40) + ",\n\n\t\"b\":\"w\""
        + "\r\n".repeat(30) + "}", figure(1080));
    figures.put("[\"\\\"" + "abcdefgh".repeat(5) + "\",1]", figure(472));
    figures.put("[\"a\\\\\"," + "1234567890,".repeat(8) + "\"z\"]", figure(608));
    figures.put("[\"abcdefg\"]", figure(416));
    figures.put("[\"abcdefghijklmno\"]", figure(424));
    figures.put("{\"a\":\"abcdefg\"}", figure(776));
    figures.put("{\"a\":\"abcdefghijklmno\"}", figure(784));
    figures.put("[\"abcdefg\",1]", figure(440));
    figures.put("[\"abcdefghijklmno\",\"x\"]", figure(496));
    figures.put("{\"a\":\"abcdefg\",\"b\":1}", figure(944));
    figures.put("[[\"abcdefg\"],{\"a\":\"abcdefghijklmno\"}]", figure(1424));
    figures.put("[\"abcdefg\"\n]", figure(424));
    figures.put("{\"a\":\"abcdefg\" }", figure(784));
    figures.put("[\"abc", new long[] {200, 864, 1344, 1664, 1984});
    figures.put("{\"a\":\"x\\\"", new long[] {392, 1504, 1984, 2944, 3264});
    figures.put("[\"a\\\\\" , \"b", new long[] {264, 1824, 2304, 3584, 3904});
    List<String> wrong = new ArrayList<>();
    for (Map.Entry<String, long[]> f : figures.entrySet()) {
      String text = f.getKey();
      long[] got = {
        JsonTree.estimate(text),
        JsonTree.ofFrame(text.getBytes(StandardCharsets.UTF_8)),
        JsonTree.ofFrame(("\uFEFF" + text).getBytes(StandardCharsets.UTF_8)),
        JsonTree.ofFrame(text.getBytes(StandardCharsets.UTF_16LE)),
        JsonTree.ofFrame(text.getBytes(StandardCharsets.UTF_16))
      };
      if (!java.util.Arrays.equals(got, f.getValue())) {
        wrong.add(text + " gave " + java.util.Arrays.toString(got));
      }
    }
    assertThat(wrong).isEmpty();
  }

  /** {@return the same figure in each of the five reads} */
  private static long[] figure(long f) {
    return new long[] {f, f, f, f, f};
  }

  /**
   * Eight megabytes of records of texts alone: the count makes nothing for each text (it asks the
   * parser for no place of it), so what it allocates stays far below the bytes. Measured in a Java
   * of its own whose compiler leaves the code as written (as code not yet run often is), so that a
   * rewriting that happens to take the allocations away cannot hide them.
   */
  @Test
  void eightMegabytesOfTextsAreCountedWithNothingMadeForEachText() throws Exception {
    byte[] json = CountAllocation.textsOnly(8);
    long figure = JsonTree.estimate(new String(json, StandardCharsets.UTF_8));
    String classPath = System.getProperty("surefire.test.class.path",
        System.getProperty("java.class.path"));
    Process run = new ProcessBuilder(
            Path.of(System.getProperty("java.home"), "bin", "java").toString(),
            "-XX:TieredStopAtLevel=1", "-Xmx512m", "-cp", classPath,
            CountAllocation.class.getName(), "8")
        .redirectErrorStream(true)
        .start();
    String said = new String(run.getInputStream().readAllBytes(), StandardCharsets.UTF_8).trim();
    assertThat(run.waitFor(2, TimeUnit.MINUTES)).as("the count's own Java ended").isTrue();
    assertThat(run.exitValue()).as("the count's own Java failed: %s", said).isZero();
    String[] parts = said.split(" ", -1);
    assertThat(parts).as("what the count's own Java printed: %s", said).hasSize(3);
    assertThat(Long.parseLong(parts[1])).as("the same figure as the text").isEqualTo(figure);
    assertThat(Long.parseLong(parts[2])).isEqualTo(json.length);
    assertThat(Long.parseLong(parts[0])).as("allocated bytes").isLessThan(json.length / 8);
  }

  private static boolean reads(byte[] json) {
    try {
      FrameCodec.mapper().readTree(json);
      return true;
    } catch (RuntimeException e) {
      return false;
    }
  }

  private static byte[] msgOfSmallRecords(int n) {
    StringBuilder b = new StringBuilder("[");
    for (int i = 0; i < n; i++) {
      b.append(i == 0 ? "" : ",").append("{\"i\":1,\"v\":\"ab\"}");
    }
    JsonNode payload = FrameCodec.mapper().readTree(b.append("]").toString());
    Frame msg = new Frame.Msg(UUID.randomUUID(), "in", false, null, payload, Map.of(), null, null,
        List.of(), List.of());
    byte[] json = FrameCodec.mapper().writeValueAsBytes(msg);
    assertThat(FrameCodec.mapper().readValue(json, Frame.class)).isInstanceOf(Frame.Msg.class);
    return json;
  }

  private static Map<String, byte[]> variants(byte[] plain) {
    String text = new String(plain, StandardCharsets.UTF_8);
    Map<String, byte[]> all = new java.util.LinkedHashMap<>();
    all.put("white space", (" \n\t\r " + text).getBytes(StandardCharsets.UTF_8));
    all.put("UTF-8 mark", ("\uFEFF" + text).getBytes(StandardCharsets.UTF_8));
    all.put("UTF-16", text.getBytes(StandardCharsets.UTF_16));
    all.put("UTF-16BE", text.getBytes(StandardCharsets.UTF_16BE));
    all.put("UTF-16LE", text.getBytes(StandardCharsets.UTF_16LE));
    all.put("UTF-32", text.getBytes(Charset.forName("UTF-32")));
    all.put("UTF-32BE", text.getBytes(Charset.forName("UTF-32BE")));
    all.put("UTF-32LE", text.getBytes(Charset.forName("UTF-32LE")));
    all.put("UTF-32LE mark", ("\uFEFF" + text).getBytes(Charset.forName("UTF-32LE")));
    return all;
  }

  private static long allocatedBy(Runnable work) {
    var threads = (com.sun.management.ThreadMXBean) ManagementFactory.getThreadMXBean();
    long id = Thread.currentThread().threadId();
    long before = threads.getThreadAllocatedBytes(id);
    work.run();
    return threads.getThreadAllocatedBytes(id) - before;
  }
}
