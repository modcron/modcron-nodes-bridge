// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.bridge;

import static com.modcron.nodes.bridge.TwoServers.await;
import static com.modcron.nodes.bridge.TwoServers.json;
import static org.assertj.core.api.Assertions.assertThat;

import com.modcron.bridge.Attachment;
import com.modcron.bridge.protocol.session.Dialler;
import com.modcron.node.HeldCaller;
import com.modcron.node.Incoming;
import com.modcron.node.Logger;
import com.modcron.node.Member;
import com.modcron.node.Members;
import com.modcron.node.Message;
import com.modcron.node.NodeMemory;
import com.modcron.node.OwnSecrets;
import com.modcron.node.ServiceRole;
import com.modcron.nodes.bridge.side.ArrivalDetails;
import com.modcron.nodes.bridge.side.Attached;
import com.modcron.nodes.bridge.side.Arrival;
import com.modcron.nodes.bridge.side.Taker;
import com.modcron.nodes.bridge.standin.BoundedMemory;
import com.modcron.nodes.bridge.standin.StandInMessage;
import com.modcron.nodes.bridge.standin.TestApp;
import java.io.IOException;
import java.net.URI;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.TreeMap;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import tools.jackson.databind.JsonNode;

/**
 * A message holds its attachments by name, so of two of one name only one would stay. An app may
 * send two such: each reaches the Bridge In's flow, the later one under a free name, and the log
 * says so.
 *
 * <p>The Modcron side is the engine's adapter (the real {@link EngineSideHost} on a {@link
 * PairingLink}), bridged to an app on the bridge library.
 */
class BridgeInSameNameTest {
  private static final Duration WITHIN = Duration.ofSeconds(20);

  @TempDir Path dir;

  @Test
  void twoAttachmentsOfOneNameSentByTheAppBothReachTheFlow() throws Exception {
    try (TestApp app = new TestApp(dir.resolve("app"), AppTest.FAST)) {
      app.start();
      Engine engine = new Engine(app.pairingCode(
          URI.create("ws://127.0.0.1:" + app.port() + "/modcron-bridge")));
      PairingLink link = new PairingLink(Duration.ofMillis(20), Duration.ofMillis(200));
      link.begin(engine, () -> engine.settings);
      try {
        await(() -> app.bridge().status().isUp(), WITHIN, "up: " + engine.text);

        app.bridge().send(new TestApp.Signup("ann@example.com", 1), image("first"),
            image("second"));

        await(() -> !engine.emitted.isEmpty(), WITHIN, "handed to the flow");
        Message message = engine.emitted.getFirst();
        assertThat(message.attachments().keySet())
            .containsExactly("image.png", "image (2).png");
        assertThat(text(message, "image.png")).isEqualTo("first");
        assertThat(text(message, "image (2).png")).isEqualTo("second");
        await(() -> !engine.renamed().isEmpty(), WITHIN, "the log says a name was changed");
        assertThat(engine.renamed()).containsExactly("Message m had two attachments named"
            + " 'image.png': the second is kept as 'image (2).png'");
      } finally {
        link.stop();
      }
    }
  }

  /** An empty attachment is put on the message by itself, with no working memory to come from. */
  @Test
  void anEmptyAttachmentOfATakenNameIsKeptToo() throws Exception {
    try (TestApp app = new TestApp(dir.resolve("app"), AppTest.FAST)) {
      app.start();
      Engine engine = new Engine(app.pairingCode(
          URI.create("ws://127.0.0.1:" + app.port() + "/modcron-bridge")));
      PairingLink link = new PairingLink(Duration.ofMillis(20), Duration.ofMillis(200));
      link.begin(engine, () -> engine.settings);
      try {
        await(() -> app.bridge().status().isUp(), WITHIN, "up: " + engine.text);

        app.bridge().send(new TestApp.Signup("ann@example.com", 1), image("first"), image(""));

        await(() -> !engine.emitted.isEmpty(), WITHIN, "handed to the flow");
        Message message = engine.emitted.getFirst();
        assertThat(message.attachments().keySet())
            .containsExactly("image.png", "image (2).png");
        assertThat(text(message, "image.png")).isEqualTo("first");
        assertThat(text(message, "image (2).png")).isEmpty();
      } finally {
        link.stop();
      }
    }
  }

  /** Attachments that hold no lease of their arrival are copied into one reserved for each. */
  @Test
  void attachmentsOfOneNameThatAreCopiedAreBothKept() throws Exception {
    Engine engine = new Engine("unused");
    Arrival arrival = new Arrival(UUID.randomUUID(), "signup", json("{\"n\": 1}"), Map.of(), 5,
        "t", List.of(), List.of(copied("first"), copied("second")), null, 0);

    new EngineSideHost(engine).hand(new Taker("in1", "signup", "", null, true,
        ArrivalDetails.NONE), arrival, null, null);

    Message message = engine.emitted.getFirst();
    assertThat(message.attachments().keySet()).containsExactly("image.png", "image (2).png");
    assertThat(text(message, "image.png")).isEqualTo("first");
    assertThat(text(message, "image (2).png")).isEqualTo("second");
    assertThat(engine.renamed()).containsExactly("Message m had two attachments named"
        + " 'image.png': the second is kept as 'image (2).png'");
  }

  private static Attached copied(String content) {
    return new Attached("image.png", "image/png",
        ByteBuffer.wrap(content.getBytes(StandardCharsets.UTF_8)));
  }

  private static String text(Message message, String name) {
    return new String(message.attachments().get(name).copyBytes(), StandardCharsets.UTF_8);
  }

  /** A file of the app's own, named {@code image.png} whatever it holds. */
  private Attachment image(String content) throws IOException {
    Path file = Files.writeString(dir.resolve(content + ".bin"), content);
    return new Attachment("image.png", "image/png", file);
  }

  /** What the engine gives a link, with a Bridge In 'signup' among its members. */
  private final class Engine implements EngineSideHost.View {
    final Map<String, String> secrets = new TreeMap<>();
    final List<Message> emitted = new CopyOnWriteArrayList<>();
    final List<String> logged = new CopyOnWriteArrayList<>();
    final NodeMemory memory = new BoundedMemory(64L << 20);
    final BridgePairing settings;
    volatile String text;

    Engine(String code) {
      settings = new BridgePairing(ServiceRole.CONNECT, null, null, null, code, null, 64, 4);
    }

    List<String> renamed() {
      return logged.stream().filter(l -> l.contains("attachments named")).toList();
    }

    @Override public String serviceName() { return "to-alpha"; }
    @Override public Members members() {
      return new Members() {
        @Override public long generation() { return 0; }
        @Override public List<Member> all() { return List.of(new SignupIn(emitted)); }
      };
    }
    @Override public Logger log() {
      return new Logger() {
        @Override public void debug(String message) {}
        @Override public void info(String message) { logged.add(message); }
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

  /** A Bridge In member named 'signup' whose flow takes what it is handed. */
  private record SignupIn(List<Message> emitted) implements Member {
    @Override public String nodeId() { return "in1"; }
    @Override public String name() { return "signups"; }
    @Override public String namespaceId() { return "ns"; }
    @Override public String flowName() { return "flow-b"; }
    @Override public String type() { return "bridge-in"; }
    @Override public boolean enabled() { return true; }
    @Override public JsonNode shown() { return json("{\"name\": \"signup\"}"); }
    @Override public void serve(JsonNode request, Duration deadline, HeldCaller caller) {}
    @Override public void emit(Message message) { emitted.add(message); }
  }
}
