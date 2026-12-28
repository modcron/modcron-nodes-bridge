// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.bridge;

import static com.modcron.nodes.bridge.TwoServers.await;
import static com.modcron.nodes.bridge.TwoServers.json;
import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

import com.modcron.bridge.protocol.Chunk;
import com.modcron.bridge.protocol.Frame;
import com.modcron.bridge.protocol.FrameCodec;
import com.modcron.bridge.protocol.session.Dialler;
import com.modcron.bridge.protocol.session.Session;
import com.modcron.node.Attachment;
import com.modcron.node.HeldCaller;
import com.modcron.node.Incoming;
import com.modcron.node.Logger;
import com.modcron.node.Member;
import com.modcron.node.MemberGone;
import com.modcron.node.MemoryLease;
import com.modcron.node.Members;
import com.modcron.node.Message;
import com.modcron.node.NodeMemory;
import com.modcron.node.Overloaded;
import com.modcron.node.OwnSecrets;
import com.modcron.node.ServiceRole;
import com.modcron.nodes.bridge.side.Never;
import com.modcron.nodes.bridge.standin.BytesAttachment;
import com.modcron.nodes.bridge.standin.OlderServer;
import com.modcron.nodes.bridge.standin.SayingNever;
import com.modcron.nodes.bridge.standin.StandInMessage;
import com.modcron.nodes.bridge.standin.StandInNode;
import com.modcron.nodes.bridge.standin.StandInServer;
import java.io.ByteArrayOutputStream;
import java.lang.reflect.Field;
import java.lang.reflect.Method;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.TreeMap;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import tools.jackson.databind.JsonNode;

/**
 * Bridge In counts a message's JSON before it is read: what its value would need is reserved in
 * the server's working memory first, from its bytes. Never room for it: the other side is told it
 * is too large, in words, and gives it up; no room now: busy, kept there and sent again, and
 * nothing later to its name overtakes it. What was reserved is held until the message is in the
 * flow or refused, and given back on every path.
 *
 * <p>Beta is the engine's adapter (the real {@link EngineSideHost} on a {@link PairingLink});
 * alpha, a stand-in server, sends with a Bridge Out, or writes a frame's JSON itself as another
 * implementation may. Beta's working memory has the figures measured on a 512 MB server (its share,
 * 64 MB, and the most it gave one reservation alone, 379.3 MB), and each of the shapes that found
 * faults goes through the count: many tiny records, one very long text, and JSON with leading
 * characters (a byte order mark, another encoding) that a scan may stop at and the frame reader
 * still takes. These are a stand-in's figures: the proof is the ladder of sizes on a real server.
 */
class CountedBeforeReadTest {
  private static final Duration WITHIN = Duration.ofSeconds(20);
  /** Beta's working memory: the share of a 512 MB server (as one reads it: 64 MB). */
  private static final long SHARE = 64L << 20;
  /**
   * The most one node may ever be given on beta, past the share only when it is given alone: about
   * what a 512 MB server gave one reservation alone (379.3 MB, measured).
   */
  private static final long EVER = 380L << 20;

  @TempDir Path dir;
  private volatile Overloaded refusal;
  /** The share beta's working memory says it has: 0 where it does not say (not counted). */
  private volatile long share = SHARE;
  /** Whether beta refuses more than it can ever give as a server on Node API 0.21 or later does. */
  private volatile boolean saysNever;
  /** The most beta can ever give one reservation: {@link #EVER}, or less for a test. */
  private volatile long ever = EVER;
  /** How many asks for working memory beta refuses for now ("not now") before it gives. */
  private final AtomicInteger notNow = new AtomicInteger();
  private final AtomicLong heldNow = new AtomicLong();
  private final List<Long> heldAtEmit = new CopyOnWriteArrayList<>();
  private final List<Long> asked = new CopyOnWriteArrayList<>();

  /** Beta's working memory: never more than {@link #EVER}; refused for now while told to. */
  private final class Memory implements NodeMemory {
    @Override
    public long share() {
      return share;
    }

    @Override
    public MemoryLease reserve(long bytes) throws Overloaded {
      asked.add(bytes);
      if (bytes > ever && saysNever) {
        throw new SayingNever("files in asked for " + bytes + " bytes of working memory; others"
            + " hold it. Try again when they finish.", true);
      }
      if (bytes > ever) {
        throw new Overloaded("files in asked for " + bytes + " bytes of working memory: more than"
            + " this server can ever give one node (heap 512 MB)");
      }
      if (notNow.getAndUpdate(n -> Math.max(0, n - 1)) > 0) {
        throw new Overloaded("files in asked for " + bytes + " bytes of working memory; others"
            + " hold it. Try again when they finish.");
      }
      heldNow.addAndGet(bytes);
      return new MemoryLease() {
        private long mine = bytes;

        @Override
        public long bytes() {
          return mine;
        }

        @Override
        public void grow(long more) {
          throw new UnsupportedOperationException();
        }

        @Override
        public synchronized Attachment attachment(String name, String contentType, byte[] data) {
          mine -= data.length;
          heldNow.addAndGet(-data.length);
          return BytesAttachment.givenUp(name, contentType, data);
        }

        @Override
        public synchronized void close() {
          heldNow.addAndGet(-mine);
          mine = 0;
        }
      };
    }

    @Override
    public MemoryLease reserve(long bytes, Duration wait) throws Overloaded {
      return reserve(bytes);
    }
  }

  /** A list of small records, {@code bytes} long or a little more. */
  private static JsonNode smallRecords(int bytes, int n) {
    StringBuilder b = new StringBuilder("{\"n\": ").append(n).append(", \"rows\": [");
    for (int i = 0; b.length() < bytes; i++) {
      b.append(i == 0 ? "" : ",").append("{\"i\":1,\"v\":\"ab\"}");
    }
    return json(b.append("]}").toString());
  }

  /** What the engine gives a link, with a Bridge In 'files' among its members. */
  private final class Engine implements EngineSideHost.View {
    final Map<String, String> secrets = new TreeMap<>();
    final List<Message> emitted = new CopyOnWriteArrayList<>();
    final Memory memory = new Memory();
    final BridgePairing settings;
    volatile String text;

    Engine(String code, Integer maxMessageMiB) {
      settings = new BridgePairing(ServiceRole.CONNECT, null, null, null, code, null,
          maxMessageMiB, 4);
    }

    @Override public String serviceName() { return "to-alpha"; }
    @Override public Members members() {
      return new Members() {
        @Override public long generation() { return 0; }
        @Override public List<Member> all() { return List.of(new FilesIn(emitted)); }
      };
    }
    @Override public Logger log() {
      return new Logger() {
        @Override public void debug(String message) {}
        @Override public void info(String message) {}
        @Override public void warn(String message) {}
        @Override public void error(String message, Throwable cause) {}
      };
    }
    @Override public NodeMemory memory() { return memory; }
    @Override public void statusText(String words) { text = words; }
    @Override public String serverId() { return "beta-id"; }
    @Override public String serverName() { return "beta"; }
    @Override public Message newMessage(Incoming incoming) {
      return new StandInMessage("m", null, incoming.traceId(), incoming.payload(), incoming.tags(),
          incoming.priority(), Map.of(), null, incoming.history(), null, 0);
    }
    @Override public OwnSecrets ownSecrets() {
      return new OwnSecrets() {
        @Override public Optional<String> get(String name) {
          synchronized (secrets) { return Optional.ofNullable(secrets.get(name)); }
        }
        @Override public void put(String name, String value) {
          synchronized (secrets) { secrets.put(name, value); }
        }
        @Override public boolean delete(String name) {
          synchronized (secrets) { return secrets.remove(name) != null; }
        }
        @Override public List<String> names() {
          synchronized (secrets) { return List.copyOf(secrets.keySet()); }
        }
      };
    }
    @Override public Path pluginData() { return dir.resolve("beta-data"); }
    @Override public Dialler dialler() { return Dialler.jdk(); }
  }

  /** A Bridge In member named 'files' whose emit is refused as {@link #refusal} says. */
  private final class FilesIn implements Member {
    private final List<Message> emitted;

    FilesIn(List<Message> emitted) {
      this.emitted = emitted;
    }

    @Override public String nodeId() { return "in1"; }
    @Override public String name() { return "files in"; }
    @Override public String namespaceId() { return "ns"; }
    @Override public String flowName() { return "flow-b"; }
    @Override public String type() { return "bridge-in"; }
    @Override public boolean enabled() { return true; }
    @Override public JsonNode shown() { return json("{\"name\": \"files\"}"); }
    @Override public void serve(JsonNode request, Duration deadline, HeldCaller caller) {}
    @Override public void emit(Message message) {
      heldAtEmit.add(heldNow.get());
      Overloaded no = refusal;
      if (no != null) {
        throw no;
      }
      emitted.add(message);
    }
  }

  private interface Body {
    void run(StandInNode<?> out, Engine engine) throws Exception;
  }

  private static boolean linkUp(PairingLink link) {
    try {
      return link.side().isUp();
    } catch (MemberGone e) {
      return false;
    }
  }

  /** The sending server of the pairing a test runs on. */
  private volatile StandInServer alphaNow;

  /** Alpha listens, with a Bridge Out to 'files'; beta, the engine's adapter, takes 'files'. */
  private void withPairing(Integer maxMessageMiB, Body body) throws Exception {
    try (StandInServer alpha = new StandInServer("alpha", dir.resolve("alpha"))) {
      alphaNow = alpha;
      alpha.pairing("to-beta", TwoServers.listening("beta", null));
      StandInNode<?> out = alpha.out("a-out", new BridgeOut.Config("to-beta", "files", null,
          null));
      alpha.start();
      alpha.redeployPairing("to-beta", TwoServers.listening("beta", alpha.address("beta")));
      Engine engine = new Engine(alpha.side("to-beta").makeCode().text(), maxMessageMiB);
      PairingLink link = new PairingLink(Duration.ofMillis(20), Duration.ofMillis(200));
      link.begin(engine, () -> engine.settings);
      try {
        await(() -> linkUp(link), WITHIN, "up: " + engine.text);
        await(() -> TwoServers.side(alpha, "to-beta").lastOffers() != null, WITHIN, "offers");
        body.run(out, engine);
      } finally {
        link.stop();
      }
    }
  }

  /** 9 MB of small records needs more than this server can ever give: given up in words. */
  @Test
  void neverRoomToReadItIsGivenUpAtTheOtherSideInWords() throws Exception {
    assumeTrue(OlderServer.refusalSaysNeverOnlyInWords(), "an older server's refusal");
    withPairing(null, (out, engine) -> {
      out.deliver(out.message(smallRecords(9 << 20, 1)));
      await(() -> out.errors().size() == 1, WITHIN, "given up in words: " + out.errors());
      assertThat(out.errors().getFirst().what()).startsWith(Never.TOO_LARGE + "Its JSON would"
          + " need about ").endsWith(" of working memory to read, more than this server can ever"
          + " give. Send less JSON in one message, or put large data in an attachment")
          .doesNotContain("512").doesNotContain("64 MB");
      assertThat(asked).as("counted before it was read").hasSize(1);
      assertThat(asked.getFirst()).as("the estimate and the bytes").isGreaterThan(EVER);
      assertThat(engine.emitted).isEmpty();
      assertThat(heldNow.get()).isZero();
      Thread.sleep(1000);
      assertThat(asked).as("never sent again").hasSize(1);
    });
  }

  /**
   * 9 MB of small records, refused by a server that says by {@code never()} that it can never give
   * it, whatever its words: given up in words.
   */
  @Test
  void neverRoomToReadSaidByTheServerIsGivenUpAtTheOtherSide() throws Exception {
    saysNever = true;
    withPairing(null, (out, engine) -> {
      out.deliver(out.message(smallRecords(9 << 20, 1)));
      await(() -> out.errors().size() == 1, WITHIN, "given up in words: " + out.errors());
      assertThat(out.errors().getFirst().what()).startsWith(Never.TOO_LARGE + "Its JSON would"
          + " need about ").endsWith(" of working memory to read, more than this server can ever"
          + " give. Send less JSON in one message, or put large data in an attachment");
      assertThat(asked).as("counted before it was read").hasSize(1);
      assertThat(engine.emitted).isEmpty();
      assertThat(heldNow.get()).isZero();
      Thread.sleep(1000);
      assertThat(asked).as("never sent again").hasSize(1);
    });
  }

  /**
   * No room now: busy, sent again with its attachment and taken whole once there is room; a
   * smaller message to the same
   * name sent after it waits for it, and what was reserved is held while the message goes into
   * the flow and given back after.
   */
  @Test
  void noRoomNowIsBusyAndNothingLaterOvertakesIt() throws Exception {
    withPairing(null, (out, engine) -> {
      notNow.set(2);
      byte[] file = new byte[300_000];
      file[123] = 7;
      out.deliver(out.message(smallRecords(1 << 20, 1)).withAttachment("f.bin",
          "application/octet-stream", file));
      out.deliver(out.message(json("{\"n\": 2}")));
      await(() -> engine.emitted.size() == 2, WITHIN, "both taken: " + out.errors());
      assertThat(engine.emitted).extracting(m -> m.payload().path("n").asInt())
          .containsExactly(1, 2);
      // refused unread twice, its chunks dropped each time; taken whole when it came again
      assertThat(engine.emitted.getFirst().attachments().get("f.bin").checksum())
          .isEqualTo(LoadTest.sha256(file));
      assertThat(asked.size()).as("refused for now twice, then given").isGreaterThanOrEqualTo(3);
      assertThat(heldAtEmit.getFirst()).as("held while it went into the flow")
          .isGreaterThan(1L << 20);
      await(() -> heldNow.get() == 0, WITHIN, "given back once in the flow");
      assertThat(out.errors()).isEmpty();
    });
  }

  /** Refused by the flow after it was read: what was reserved is given back too. */
  @Test
  void whatWasReservedIsGivenBackWhenTheFlowRefusesIt() throws Exception {
    refusal = new Overloaded("files in: the inbox of write is closed for want of memory; try"
        + " again later");
    withPairing(null, (out, engine) -> {
      out.deliver(out.message(smallRecords(1 << 20, 1)));
      await(() -> heldAtEmit.size() >= 1, WITHIN, "handed to the flow");
      await(() -> heldNow.get() == 0, WITHIN, "given back after the refusal");
      refusal = null;
      await(() -> engine.emitted.size() == 1, WITHIN, "taken later");
      await(() -> heldNow.get() == 0, WITHIN, "given back once in the flow");
    });
  }

  /**
   * Read, as it was given alone past the share, then refused by the flow, which says only "not
   * now": counted larger than all the inboxes can hold together, no inbox can ever take it, so it
   * is too large, in words, and given up at the other side.
   */
  @Test
  void countedLargerThanAllTheInboxesAndRefusedByTheFlowIsTooLarge() throws Exception {
    refusal = new Overloaded("files in: the inbox of write is closed for want of memory; try"
        + " again later");
    withPairing(null, (out, engine) -> {
      out.deliver(out.message(smallRecords(2 << 20, 1)));
      await(() -> out.errors().size() == 1, WITHIN, "given up in words: " + out.errors());
      assertThat(asked.getFirst()).as("counted past the share").isBetween(SHARE, EVER);
      assertThat(out.errors().getFirst().what()).startsWith(Never.TOO_LARGE + "It needs about ")
          .endsWith(" of working memory, more than all the inboxes may hold in memory");
      assertThat(heldAtEmit).hasSize(1);
      await(() -> heldNow.get() == 0, WITHIN, "given back");
    });
  }

  /**
   * One very long text, as long as a frame can carry, is counted before it is read (no more than it
   * needs) and taken whole. It never comes past the share: a text needs about a byte of working
   * memory a character beside its JSON's bytes, and a frame's JSON is at most 16 MB, so a text
   * comes to about half of a 512 MB server's share at most.
   */
  @Test
  void oneVeryLongTextIsCountedAndTakenWhole() throws Exception {
    int chars = FrameCodec.MAX_JSON_BYTES - 1024;
    String text = "abcdefgh".repeat(chars / 8);
    withPairing(null, (out, engine) -> {
      out.deliver(out.message(json("{\"n\": 1, \"text\": \"" + text + "\"}")));
      await(() -> engine.emitted.size() == 1, WITHIN, "taken");
      assertThat(asked).as("counted before it was read").hasSize(1);
      assertThat(asked.getFirst()).as("its text and its bytes, within the share")
          .isGreaterThan(chars * 3L / 2).isLessThan(SHARE);
      assertThat(engine.emitted.getFirst().payload().path("text").asString()).hasSize(chars);
      await(() -> heldNow.get() == 0, WITHIN, "given back once in the flow");
    });
  }

  /**
   * Many tiny records in a frame whose JSON starts with a byte order mark, or is in UTF-16: the
   * count reads them as the frame reader would and never counts them smaller than the same JSON
   * plain.
   */
  @Test
  void leadingCharactersAreNeverCountedSmall() throws Exception {
    withPairing(null, (out, engine) -> {
      String records = smallRecords(1 << 20, 1).toString();
      sendJson(utf8(frameJson(records)));
      await(() -> asked.size() == 1, WITHIN, "the plain one counted");
      long plain = asked.getFirst();
      assertThat(plain).as("tiny records count many times their bytes").isGreaterThan(20L << 20);
      byte[] bom = utf8("\uFEFF" + frameJson(records));
      sendJson(bom);
      await(() -> asked.size() == 2, WITHIN, "the one with a byte order mark counted");
      assertThat(asked.get(1)).as("with a byte order mark").isGreaterThanOrEqualTo(plain);
      sendJson(frameJson(records).getBytes(StandardCharsets.UTF_16LE));
      await(() -> asked.size() == 3, WITHIN, "the one in UTF-16 counted");
      assertThat(asked.get(2)).as("in UTF-16").isGreaterThanOrEqualTo(plain);
    });
  }

  private static byte[] utf8(String text) {
    return text.getBytes(StandardCharsets.UTF_8);
  }

  /** A message frame's JSON to 'files' with this payload, as the frame writer writes one. */
  private static String frameJson(String payload) {
    return "{\"t\":\"msg\",\"id\":\"" + UUID.randomUUID() + "\",\"to\":\"files\",\"call\":false,"
        + "\"payload\":" + payload + "}";
  }

  /**
   * Alpha writes a frame's JSON itself, these very bytes, as another implementation may: in parts
   * of a transport message each, through its session's own encryption.
   */
  private void sendJson(byte[] json) throws Exception {
    Session session = alphaSession();
    Method encrypted = Session.class.getDeclaredMethod("sendEncrypted", byte[].class);
    encrypted.setAccessible(true);
    // the session's send lock held across the parts: nothing else it sends comes between them
    Field sendLock = Session.class.getDeclaredField("sendLock");
    sendLock.setAccessible(true);
    java.util.concurrent.locks.Lock lock = (java.util.concurrent.locks.Lock) sendLock.get(session);
    int part = FrameCodec.MAX_PART_BYTES;
    lock.lock();
    try {
      for (int at = 0; at < json.length; at += part) {
        int n = Math.min(part, json.length - at);
        ByteArrayOutputStream plaintext = new ByteArrayOutputStream(n + 1);
        plaintext.write(at + n < json.length ? FrameCodec.JSON_PART : FrameCodec.JSON);
        plaintext.write(json, at, n);
        encrypted.invoke(session, (Object) plaintext.toByteArray());
      }
    } finally {
      lock.unlock();
    }
  }

  /**
   * A server that does not say its share (0) cannot tell what all the inboxes may hold: a message
   * the flow refuses for now is busy there, kept and taken later, however large it was counted.
   */
  @Test
  void withNoShareToGoByNotNowStaysBusy() throws Exception {
    share = 0;
    refusal = new Overloaded("files in: the inbox of write is closed for want of memory; try"
        + " again later");
    withPairing(null, (out, engine) -> {
      out.deliver(out.message(smallRecords(2 << 20, 1)));
      await(() -> heldAtEmit.size() >= 2, WITHIN, "refused for now and sent again");
      assertThat(asked.getFirst()).as("counted past what a share would be").isGreaterThan(SHARE);
      refusal = null;
      await(() -> engine.emitted.size() == 1, WITHIN, "taken later: " + out.errors());
      assertThat(out.errors()).isEmpty();
      await(() -> heldNow.get() == 0, WITHIN, "given back once in the flow");
    });
  }

  /**
   * A frame larger than the largest message this side takes is refused as too large from its
   * size, before anything is counted or reserved for it.
   */
  @Test
  void largerThanTheLargestMessageIsRefusedBeforeItIsCounted() throws Exception {
    withPairing(1, (out, engine) -> {
      sendJson(utf8(frameJson(smallRecords(2 << 20, 1).toString())));
      // frames are read in turn: once the next one is in, the one before was dealt with
      out.deliver(out.message(json("{\"n\": 2}")));
      await(() -> engine.emitted.size() == 1, WITHIN, "the next one taken: " + out.errors());
      assertThat(engine.emitted.getFirst().payload().path("n").asInt()).isEqualTo(2);
      assertThat(asked).as("nothing counted or reserved for it").isEmpty();
    });
  }

  /**
   * A frame counted and given room, which then does not read as a frame, ends the session: the
   * room reserved for it is given back with it.
   */
  @Test
  void roomForAFrameThatDoesNotReadIsGivenBackWhenTheSessionEnds() throws Exception {
    withPairing(null, (out, engine) -> {
      String records = smallRecords(1 << 20, 1).toString();
      sendJson(utf8("{\"t\":\"no-such-kind\",\"id\":\"" + UUID.randomUUID()
          + "\",\"payload\":" + records + "}"));
      await(() -> asked.size() == 1, WITHIN, "counted");
      assertThat(asked.getFirst()).as("given room to read it").isLessThan(EVER);
      await(() -> heldNow.get() == 0, WITHIN, "given back when the session ended");
      out.deliver(out.message(json("{\"n\": 2}")));
      await(() -> engine.emitted.size() == 1, WITHIN, "taken on the next session");
    });
  }

  /** Alpha's session with beta now, once it is up. */
  private Session alphaSession() throws Exception {
    await(() -> TwoServers.side(alphaNow, "to-beta").isUp(), WITHIN, "alpha up");
    Field current = com.modcron.nodes.bridge.side.Side.class.getDeclaredField("current");
    current.setAccessible(true);
    return (Session) current.get(TwoServers.side(alphaNow, "to-beta"));
  }

  /**
   * A message's attachments are reserved in working memory at their size as the message arrives,
   * before any of their chunks: alpha sends the message's frame alone, and beta holds the room.
   */
  @Test
  void theAttachmentsAreReservedAtTheirSizeAsTheyArrive() throws Exception {
    withPairing(null, (out, engine) -> {
      Frame msg = new Frame.Msg(UUID.randomUUID(), "files", false, null, json("{\"n\": 1}"),
          Map.of(), null, null, List.of(), List.of(new Frame.AttachmentInfo("f.bin",
              "application/octet-stream", 300_000, "00".repeat(32))));
      sendJson(FrameCodec.mapper().writeValueAsBytes(msg));
      await(() -> heldNow.get() == 300_000, WITHIN,
          "the attachment's room held before its chunks: " + heldNow.get());
      assertThat(asked).as("its size reserved").contains(300_000L);
      assertThat(engine.emitted).as("not taken before its chunks").isEmpty();
    });
  }

  /**
   * Attachments larger than the server can ever give, as an older server says it in its words:
   * the other side is told in the plugin's words that it is too large and gives it up, never
   * sending it again.
   */
  @Test
  void attachmentsTheServerCanNeverHoldAreGivenUpInWords() throws Exception {
    assumeTrue(OlderServer.refusalSaysNeverOnlyInWords(), "an older server's refusal");
    attachmentsTheServerCanNeverHoldAreGivenUp();
  }

  /** The same, as a server on Node API 0.21 or later says it by {@code never()}. */
  @Test
  void attachmentsTheServerSaysItCanNeverHoldAreGivenUp() throws Exception {
    saysNever = true;
    attachmentsTheServerCanNeverHoldAreGivenUp();
  }

  /** Two attachments the server can never hold: the words say them both. */
  @Test
  void twoAttachmentsTheServerSaysItCanNeverHoldAreNamedBoth() throws Exception {
    saysNever = true;
    ever = 1 << 20;
    withPairing(null, (out, engine) -> {
      out.deliver(out.message(json("{\"n\": 1}"))
          .withAttachment("a.bin", "application/octet-stream", new byte[1 << 20])
          .withAttachment("b.bin", "application/octet-stream", new byte[1 << 20]));
      await(() -> out.errors().size() == 1, WITHIN, "given up in words: " + out.errors());
      assertThat(out.errors().getFirst().what()).isEqualTo(Never.TOO_LARGE + "Its attachments"
          + " would need about 2 MB of working memory, more than this server can ever give."
          + " Send smaller attachments, or split them over several messages");
      assertThat(engine.emitted).isEmpty();
    });
  }

  /**
   * Its JSON, one long text, is counted before it is read and fits; its attachment never does:
   * refused once, nothing of it left held (the room its JSON was read in given back), never sent
   * again, and the next message to the same name taken without waiting for it.
   */
  private void attachmentsTheServerCanNeverHoldAreGivenUp() throws Exception {
    ever = 1 << 20;
    withPairing(null, (out, engine) -> {
      out.deliver(out.message(json("{\"n\": 1, \"text\": \"" + "x".repeat(200_000) + "\"}"))
          .withAttachment("f.bin", "application/octet-stream", new byte[2 << 20]));
      await(() -> out.errors().size() == 1, WITHIN, "given up in words: " + out.errors());
      assertThat(asked).as("its JSON counted and given room first")
          .anySatisfy(a -> assertThat(a).isGreaterThan(200_000L).isLessThan(1L << 20));
      assertThat(out.errors().getFirst().what()).isEqualTo(Never.TOO_LARGE + "Its attachment"
          + " would need about 2 MB of working memory, more than this server can ever give."
          + " Send smaller attachments, or split them over several messages");
      assertThat(engine.emitted).isEmpty();
      assertThat(heldNow.get()).isZero();
      int asks = asked.size();
      Thread.sleep(1000);
      assertThat(asked).as("never sent again").hasSize(asks);
      assertThat(heldNow.get()).as("nothing of it left held").isZero();
      out.deliver(out.message(json("{\"n\": 2}")));
      await(() -> engine.emitted.size() == 1, Duration.ofSeconds(5),
          "the next message to 'files' not held for it: " + out.errors());
      assertThat(out.errors()).as("one answer for it, the first").hasSize(1);
    });
  }

  /**
   * A message whose JSON is under the largest message but whose attachments take it over is
   * refused as too large as it arrives: nothing reserved for it, the session goes on. Alpha writes
   * the frame itself (its own sender checks the size before sending).
   */
  @Test
  void attachmentsThatTakeAMessageOverTheLargestAreRefusedBeforeAnythingIsReserved()
      throws Exception {
    withPairing(1, (out, engine) -> {
      Frame msg = new Frame.Msg(UUID.randomUUID(), "files", false, null, json("{\"n\": 1}"),
          Map.of(), null, null, List.of(), List.of(new Frame.AttachmentInfo("f.bin",
              "application/octet-stream", 2 << 20, "00".repeat(32))));
      sendJson(FrameCodec.mapper().writeValueAsBytes(msg));
      Thread.sleep(1500);
      assertThat(asked).as("nothing reserved for its attachment").doesNotContain(2L << 20);
      assertThat(heldNow.get()).isZero();
      out.deliver(out.message(json("{\"n\": 2}")));
      await(() -> engine.emitted.size() == 1, WITHIN, "the session goes on: " + out.errors());
    });
  }

  /**
   * A message with an attachment refused before it was read: the attachment's chunks that follow
   * it are dropped as they come, on the same session, which stays open; sent again, it is taken
   * whole.
   */
  @Test
  void theChunksOfAMessageRefusedUnreadAreDroppedOnTheSameSession() throws Exception {
    withPairing(null, (out, engine) -> {
      Session before = alphaSession();
      notNow.set(1);
      byte[] file = new byte[300_000];
      file[7] = 9;
      out.deliver(out.message(smallRecords(1 << 20, 1)).withAttachment("f.bin",
          "application/octet-stream", file));
      await(() -> engine.emitted.size() == 1, WITHIN, "taken: " + out.errors());
      assertThat(asked.size()).as("refused for now once, then given").isGreaterThanOrEqualTo(2);
      assertThat(engine.emitted.getFirst().attachments().get("f.bin").checksum())
          .isEqualTo(LoadTest.sha256(file));
      assertThat(alphaSession()).as("the session the chunks were dropped on stayed open")
          .isSameAs(before);
      assertThat(out.errors()).isEmpty();
    });
  }

  /**
   * The first of a message's two attachments does not match its sha256: the message is refused
   * and its room given back, and the second one's chunks, already on their way, are dropped on the
   * same session, which stays open for the next message.
   */
  @Test
  void theLaterAttachmentsOfAMessageRefusedForItsFirstAreDroppedOnTheSameSession()
      throws Exception {
    withPairing(null, (out, engine) -> {
      Session before = alphaSession();
      byte[] file = new byte[1_000];
      String another = LoadTest.sha256(new byte[] {1});
      UUID id = UUID.randomUUID();
      before.send(new Frame.Msg(id, "files", false, null, json("{\"n\": 1}"), Map.of(), 5, "t",
          List.of(), List.of(
              new Frame.AttachmentInfo("changed.bin", "application/octet-stream", 1_000, another),
              new Frame.AttachmentInfo("whole.bin", "application/octet-stream", 1_000,
                  LoadTest.sha256(file)))));
      before.send(new Chunk(id, 0, 0, ByteBuffer.wrap(file)));
      before.send(new Chunk(id, 1, 0, ByteBuffer.wrap(file)));
      // read in turn: once the next message is in, those chunks were dealt with
      out.deliver(out.message(json("{\"n\": 2}")));
      await(() -> engine.emitted.size() == 1, WITHIN, "the next one taken: " + out.errors());
      assertThat(engine.emitted.getFirst().payload().path("n").asInt()).isEqualTo(2);
      assertThat(before.closeReason()).as("the session stayed open").isNull();
      assertThat(alphaSession()).isSameAs(before);
      await(() -> heldNow.get() == 0, WITHIN, "the room given back");
    });
  }

  /** A message whose two attachments both match their sha256 is taken whole, on the same session. */
  @Test
  void aMessageWithTwoAttachmentsIsTakenWithBothWhole() throws Exception {
    withPairing(null, (out, engine) -> {
      Session before = alphaSession();
      byte[] one = new byte[100_000];
      one[7] = 1;
      byte[] two = new byte[150_000];
      two[7] = 2;
      out.deliver(out.message(json("{\"n\": 1}"))
          .withAttachment("one.bin", "application/octet-stream", one)
          .withAttachment("two.bin", "application/octet-stream", two));
      await(() -> engine.emitted.size() == 1, WITHIN, "taken: " + out.errors());
      Map<String, Attachment> taken = engine.emitted.getFirst().attachments();
      assertThat(taken).containsOnlyKeys("one.bin", "two.bin");
      assertThat(taken.get("one.bin").checksum()).isEqualTo(LoadTest.sha256(one));
      assertThat(taken.get("two.bin").checksum()).isEqualTo(LoadTest.sha256(two));
      assertThat(alphaSession()).isSameAs(before);
      assertThat(out.errors()).isEmpty();
    });
  }

  /** One transport message of JSON or less is read without being counted. */
  @Test
  void aSmallMessageIsReadWithoutBeingCounted() throws Exception {
    withPairing(null, (out, engine) -> {
      out.deliver(out.message(json("{\"n\": 1}")));
      await(() -> engine.emitted.size() == 1, WITHIN, "taken");
      assertThat(asked).isEmpty();
    });
  }
}
