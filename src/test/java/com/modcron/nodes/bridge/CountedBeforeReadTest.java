// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.bridge;

import static com.modcron.nodes.bridge.TwoServers.await;
import static com.modcron.nodes.bridge.TwoServers.json;
import static org.assertj.core.api.Assertions.assertThat;

import com.modcron.bridge.protocol.session.Dialler;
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
import com.modcron.nodes.bridge.standin.StandInMessage;
import com.modcron.nodes.bridge.standin.StandInNode;
import com.modcron.nodes.bridge.standin.StandInServer;
import java.nio.file.Path;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.TreeMap;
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
 * alpha, a stand-in server, sends with a Bridge Out.
 */
class CountedBeforeReadTest {
  private static final Duration WITHIN = Duration.ofSeconds(20);
  /** Beta's working memory: what all its inboxes can hold together. */
  private static final long SHARE = 64L << 20;
  /** The most one node may ever be given on beta: past the share only when it is given alone. */
  private static final long EVER = 4 * SHARE;

  @TempDir Path dir;
  private volatile Overloaded refusal;
  /** How many asks for working memory beta refuses for now ("not now") before it gives. */
  private final AtomicInteger notNow = new AtomicInteger();
  private final AtomicLong heldNow = new AtomicLong();
  private final List<Long> heldAtEmit = new CopyOnWriteArrayList<>();
  private final List<Long> asked = new CopyOnWriteArrayList<>();

  /** Beta's working memory: never more than {@link #EVER}; refused for now while told to. */
  private final class Memory implements NodeMemory {
    @Override
    public long share() {
      return SHARE;
    }

    @Override
    public MemoryLease reserve(long bytes) throws Overloaded {
      asked.add(bytes);
      if (bytes > EVER) {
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

  /** Alpha listens, with a Bridge Out to 'files'; beta, the engine's adapter, takes 'files'. */
  private void withPairing(Integer maxMessageMiB, Body body) throws Exception {
    try (StandInServer alpha = new StandInServer("alpha", dir.resolve("alpha"))) {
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

  /** 8 MB of small records needs more than this server can ever give: given up in words. */
  @Test
  void neverRoomToReadItIsGivenUpAtTheOtherSideInWords() throws Exception {
    withPairing(null, (out, engine) -> {
      out.deliver(out.message(smallRecords(8 << 20, 1)));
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
