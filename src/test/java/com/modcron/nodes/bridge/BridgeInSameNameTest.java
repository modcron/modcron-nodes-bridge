// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.bridge;

import static com.modcron.nodes.bridge.TwoServers.await;
import static com.modcron.nodes.bridge.TwoServers.json;
import static org.assertj.core.api.Assertions.assertThat;

import com.modcron.bridge.Attachment;
import com.modcron.bridge.BridgeListener;
import com.modcron.bridge.protocol.session.Dialler;
import com.modcron.node.HeldCaller;
import com.modcron.node.Incoming;
import com.modcron.node.Logger;
import com.modcron.node.Member;
import com.modcron.node.MemberGone;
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
import java.io.UncheckedIOException;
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
import java.util.stream.Stream;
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

  @Test
  void aNameWithANewlineOrOver255BytesIsCleanedAndTheMessageTaken() throws Exception {
    try (TestApp app = new TestApp(dir.resolve("app"), AppTest.FAST)) {
      app.start();
      Engine engine = new Engine(app.pairingCode(
          URI.create("ws://127.0.0.1:" + app.port() + "/modcron-bridge")));
      PairingLink link = new PairingLink(Duration.ofMillis(20), Duration.ofMillis(200));
      link.begin(engine, () -> engine.settings);
      try {
        await(() -> app.bridge().status().isUp(), WITHIN, "up: " + engine.text);
        Path file = Files.writeString(dir.resolve("first.bin"), "first");
        Path other = Files.writeString(dir.resolve("second.bin"), "second");

        app.bridge().send(new TestApp.Signup("ann@example.com", 1),
            new Attachment("in\nvoice.png", "image/png", file),
            new Attachment("x".repeat(296) + ".png", "image/png", other));

        await(() -> !engine.emitted.isEmpty(), WITHIN, "handed to the flow");
        Message message = engine.emitted.getFirst();
        String cut = "x".repeat(251) + ".png";
        assertThat(message.attachments().keySet()).containsExactly("invoice.png", cut);
        assertThat(text(message, "invoice.png")).isEqualTo("first");
        assertThat(text(message, cut)).isEqualTo("second");
        await(() -> !engine.logged.stream().filter(l -> l.startsWith("Message m ")).toList()
            .isEmpty(), WITHIN, "the log says names were changed");
        assertThat(engine.logged.stream().filter(l -> l.startsWith("Message m "))).singleElement()
            .asString().doesNotContain("\n")
            .startsWith("Message m had 2 attachment names that cannot be used as they are:"
                + " 'in\\nvoice.png' is kept as 'invoice.png', 'xxx")
            .contains("…");
      } finally {
        link.stop();
      }
    }
  }

  /**
   * The app keeps its own copy of an attachment until the message is taken. Changed there between
   * two sends, it no longer matches its sha256, and the words that say so come back to the app.
   */
  @Test
  void theWordsForAnAttachmentThatDoesNotMatchShowItsNameOnOneLine() throws Exception {
    try (TestApp app = new TestApp(dir.resolve("app"), AppTest.FAST)) {
      app.start();
      Engine engine = new Engine(app.pairingCode(
          URI.create("ws://127.0.0.1:" + app.port() + "/modcron-bridge")));
      List<String> givenUp = new CopyOnWriteArrayList<>();
      app.bridge().addListener(new BridgeListener() {
        @Override public void givenUp(UUID messageId, String name, String words) {
          givenUp.add(words);
        }
      });
      // busy the first time, so that the app sends the message again from its copy
      engine.beforeTaking = () -> {
        engine.beforeTaking = () -> {};
        changeTheCopies(dir.resolve("app"));
        throw new MemberGone("deployed again");
      };
      PairingLink link = new PairingLink(Duration.ofMillis(20), Duration.ofMillis(200));
      link.begin(engine, () -> engine.settings);
      try {
        await(() -> app.bridge().status().isUp(), WITHIN, "up: " + engine.text);
        Path file = Files.writeString(dir.resolve("first.bin"), "first");

        app.bridge().send(new TestApp.Signup("ann@example.com", 1),
            new Attachment("in\nvoice.png", "image/png", file));

        await(() -> !givenUp.isEmpty(), WITHIN, "refused in words");
        assertThat(givenUp).singleElement().asString().doesNotContain("\n")
            .contains("the attachment 'in\\nvoice.png' does not match its sha256");
        assertThat(engine.emitted).isEmpty();
      } finally {
        link.stop();
      }
    }
  }

  private static void changeTheCopies(Path appData) {
    try (Stream<Path> files = Files.walk(appData)) {
      for (Path copy : files.filter(f -> Files.isRegularFile(f)
          && f.getParent().endsWith("att")).toList()) {
        Files.writeString(copy, "other");
      }
    } catch (IOException e) {
      throw new UncheckedIOException(e);
    }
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
    volatile Runnable beforeTaking = () -> {};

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
        @Override public List<Member> all() { return List.of(new SignupIn(Engine.this)); }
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
  private record SignupIn(Engine engine) implements Member {
    @Override public String nodeId() { return "in1"; }
    @Override public String name() { return "signups"; }
    @Override public String namespaceId() { return "ns"; }
    @Override public String flowName() { return "flow-b"; }
    @Override public String type() { return "bridge-in"; }
    @Override public boolean enabled() { return true; }
    @Override public JsonNode shown() { return json("{\"name\": \"signup\"}"); }
    @Override public void serve(JsonNode request, Duration deadline, HeldCaller caller) {}
    @Override public void emit(Message message) {
      engine.beforeTaking.run();
      engine.emitted.add(message);
    }
  }
}
