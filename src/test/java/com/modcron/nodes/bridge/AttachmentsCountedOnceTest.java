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
import java.util.concurrent.atomic.AtomicLong;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import tools.jackson.databind.JsonNode;

/**
 * An attachment that arrives is counted once, in the working memory reserved for it as it
 * arrives, and handed to the flow as it was received: the array leaves the reservation and the
 * message is counted from then on, never a second copy beside it. A pairing whose largest message
 * is left empty takes at most what the server's working memory can hold, and says so in words
 * before anything is sent.
 *
 * <p>Beta is the engine's adapter (the real {@link EngineSideHost} on a {@link PairingLink});
 * alpha, a stand-in server, sends with a Bridge Out.
 */
class AttachmentsCountedOnceTest {
  private static final Duration WITHIN = Duration.ofSeconds(20);
  private static final long SHARE = 8L << 20;

  @TempDir Path dir;

  /** A server's working memory of {@link #SHARE}, which records the arrays it is given. */
  private static final class Share implements NodeMemory {
    final AtomicLong held = new AtomicLong();
    final List<byte[]> givenUp = new CopyOnWriteArrayList<>();

    @Override
    public long share() {
      return SHARE;
    }

    @Override
    public MemoryLease reserve(long bytes) throws Overloaded {
      if (held.addAndGet(bytes) > SHARE) {
        held.addAndGet(-bytes);
        throw new Overloaded("asked for " + bytes + " bytes, more than this server holds");
      }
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
        public Attachment attachment(String name, String contentType, byte[] data) {
          givenUp.add(data);
          mine -= data.length;
          held.addAndGet(-data.length);
          return BytesAttachment.givenUp(name, contentType, data);
        }

        @Override
        public synchronized void close() {
          held.addAndGet(-mine);
          mine = 0;
        }
      };
    }

    @Override
    public MemoryLease reserve(long bytes, Duration wait) throws Overloaded {
      return reserve(bytes);
    }
  }

  /** What the engine gives a link, with a Bridge In 'files' among its members. */
  private final class Engine implements EngineSideHost.View {
    final Share memory = new Share();
    final Map<String, String> secrets = new TreeMap<>();
    final List<Message> emitted = new CopyOnWriteArrayList<>();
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

  /** A Bridge In member named 'files' whose flow takes what it is handed. */
  private record FilesIn(List<Message> emitted) implements Member {
    @Override public String nodeId() { return "in1"; }
    @Override public String name() { return "files in"; }
    @Override public String namespaceId() { return "ns"; }
    @Override public String flowName() { return "flow-b"; }
    @Override public String type() { return "bridge-in"; }
    @Override public boolean enabled() { return true; }
    @Override public JsonNode shown() { return json("{\"name\": \"files\"}"); }
    @Override public void serve(JsonNode request, Duration deadline, HeldCaller caller) {}
    @Override public void emit(Message message) { emitted.add(message); }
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
  private void withPairing(Body body) throws Exception {
    // the largest message left empty: it follows the working memory
    withPairing(null, body);
  }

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

  @Test
  void anAttachmentThatArrivesIsHandedToTheFlowAsReceivedNotCopied() throws Exception {
    withPairing((out, engine) -> {
      byte[] sent = new byte[3 << 20];
      sent[12345] = 7;
      out.deliver(out.message(json("{\"n\": 1}")).withAttachment("talk.wav", "audio/wav", sent));
      await(() -> engine.emitted.size() == 1, WITHIN, "handed to the flow");
      Attachment handed = engine.emitted.getFirst().attachments().get("talk.wav");
      assertThat(handed.checksum()).isEqualTo(LoadTest.sha256(sent));
      // the array the flow has is the one the working memory was given up: one copy, counted
      assertThat(engine.memory.givenUp).as("arrays the working memory was given up").hasSize(1);
      assertThat(handed.bytesDoNotModify()).isSameAs(engine.memory.givenUp.getFirst());
      await(() -> engine.memory.held.get() == 0, WITHIN, "the reservation given back");
      assertThat(out.errors()).isEmpty();
    });
  }

  @Test
  void aLargestMessageTheOperatorSetIsKeptEvenAboveTheWorkingMemory() throws Exception {
    assertThat(new BridgePairing(ServiceRole.LISTEN, null, "/a", null, null, null, 64, 4)
        .maxMessageBytes(SHARE)).isEqualTo(64L << 20);
    assertThat(new BridgePairing(ServiceRole.LISTEN, null, "/a", null, null, null, null, 4)
        .maxMessageBytes(SHARE)).isEqualTo(SHARE);
    assertThat(new BridgePairing(ServiceRole.LISTEN, null, "/a", null, null, null, null, 4)
        .maxMessageBytes(0)).as("nothing counted").isEqualTo(64L << 20);
    // set to 16 MiB on a server holding 8 MiB: a 10 MiB message is not refused as too large;
    // it waits for working memory (busy), as it did before
    withPairing(16, (out, engine) -> {
      out.deliver(out.message(json("{\"n\": 1}")).withAttachment("talk.wav", "audio/wav",
          new byte[10 << 20]));
      Thread.sleep(3000);
      assertThat(out.errors()).as("not refused as too large").isEmpty();
      assertThat(engine.emitted).as("no room for it in 8 MiB").isEmpty();
      assertThat(engine.memory.held.get()).isZero();
    });
  }

  @Test
  void aMessageLargerThanTheWorkingMemoryIsRefusedInWordsWhenTheLargestIsLeftEmpty()
      throws Exception {
    withPairing((out, engine) -> {
      out.deliver(out.message(json("{\"n\": 1}")).withAttachment("talk.wav", "audio/wav",
          new byte[10 << 20]));
      await(() -> out.errors().size() == 1, WITHIN, "refused in words: " + out.errors());
      assertThat(out.errors().getFirst().what()).isEqualTo("too large: 10 MB; beta takes at"
          + " most 8 MB. To send it, raise the largest message in beta's pairing.");
      assertThat(engine.emitted).isEmpty();
      assertThat(engine.memory.held.get()).isZero();
    });
  }
}
