// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.bridge;

import static com.modcron.nodes.bridge.TwoServers.await;
import static com.modcron.nodes.bridge.TwoServers.json;
import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

import com.modcron.bridge.protocol.session.Dialler;
import com.modcron.node.HeldCaller;
import com.modcron.node.Incoming;
import com.modcron.node.Logger;
import com.modcron.node.Member;
import com.modcron.node.MemberGone;
import com.modcron.node.Members;
import com.modcron.node.Message;
import com.modcron.node.NodeMemory;
import com.modcron.node.Overloaded;
import com.modcron.node.OwnSecrets;
import com.modcron.node.ServiceRole;
import com.modcron.nodes.bridge.standin.OlderServer;
import com.modcron.nodes.bridge.standin.SayingNever;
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
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import tools.jackson.databind.JsonNode;

/**
 * A message the server refuses for ever (more than it can ever give: "never") is refused to the
 * other side as too large, in words, so it is given up there and never sent again; one refused for
 * now stays busy and is taken once there is room. The server says "never" by {@code never()} where
 * it has it (Node API 0.21), else in its words.
 *
 * <p>Beta is the engine's adapter (the real {@link EngineSideHost} on a {@link PairingLink});
 * alpha, a stand-in server, sends with a Bridge Out.
 */
class RefusedForEverTest {
  private static final Duration WITHIN = Duration.ofSeconds(20);
  private static final String NEVER_WORDS = "files in asked for 800 MB of working memory: more"
      + " than this server can ever give one node (heap 512 MB)";
  private static final String NOT_NOW_WORDS = "files in: the inbox of write is closed for want of"
      + " memory; try again later";

  @TempDir Path dir;
  private volatile Overloaded refusal;
  private final AtomicInteger tries = new AtomicInteger();

  /** What the engine gives a link, with a Bridge In 'files' among its members. */
  private final class Engine implements EngineSideHost.View {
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
    @Override public NodeMemory memory() { return NodeMemory.UNCOUNTED; }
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
      Overloaded no = refusal;
      if (no != null) {
        tries.incrementAndGet();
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

  /** An older server says it in its words. */
  @Test
  void neverInTheServersWordsIsGivenUpAtTheOtherSide() throws Exception {
    assumeTrue(OlderServer.refusalSaysNeverOnlyInWords(), "an older server's refusal");
    refusal = new Overloaded(NEVER_WORDS);
    withPairing(null, (out, engine) -> {
      out.deliver(out.message(json("{\"n\": 1}")));
      await(() -> out.errors().size() == 1, WITHIN, "given up in words: " + out.errors());
      assertThat(out.errors().getFirst().what()).isEqualTo("Too large for the flow of"
          + " 'files': it will never be taken");
      assertThat(engine.emitted).isEmpty();
      Thread.sleep(1000);
      assertThat(tries.get()).as("never sent again").isEqualTo(1);
    });
  }

  /** A server on Node API 0.21 or later says it by {@code never()}, whatever its words. */
  @Test
  void neverSaidByTheServerIsGivenUpAtTheOtherSide() throws Exception {
    refusal = new SayingNever(NOT_NOW_WORDS, true);
    withPairing(null, (out, engine) -> {
      out.deliver(out.message(json("{\"n\": 1}")));
      await(() -> out.errors().size() == 1, WITHIN, "given up in words: " + out.errors());
      assertThat(out.errors().getFirst().what()).isEqualTo("Too large for the flow of"
          + " 'files': it will never be taken");
      assertThat(engine.emitted).isEmpty();
    });
  }

  /** "Not now" stays busy: kept by the other side, sent again and taken once there is room. */
  @Test
  void notNowStaysBusyAndIsTakenLater() throws Exception {
    refusal = new SayingNever(NEVER_WORDS, false);
    withPairing(null, (out, engine) -> {
      out.deliver(out.message(json("{\"n\": 1}")));
      await(() -> tries.get() >= 2, WITHIN, "sent again");
      assertThat(out.errors()).isEmpty();
      refusal = null;
      await(() -> engine.emitted.size() == 1, WITHIN, "taken once there is room");
      assertThat(out.errors()).isEmpty();
    });
  }
}
