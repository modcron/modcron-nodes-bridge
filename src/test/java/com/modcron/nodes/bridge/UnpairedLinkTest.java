// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.bridge;

import static com.modcron.nodes.bridge.TwoServers.await;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.modcron.bridge.protocol.session.Dialler;
import com.modcron.node.Incoming;
import com.modcron.node.Logger;
import com.modcron.node.Members;
import com.modcron.node.Member;
import com.modcron.node.MemberGone;
import com.modcron.node.Message;
import com.modcron.node.NodeMemory;
import com.modcron.node.OwnSecrets;
import com.modcron.nodes.bridge.standin.StandInServer;
import java.nio.file.Path;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.TreeMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** A connecting pairing with no code yet is unpaired, and connects on its own once the code is set. */
class UnpairedLinkTest {
  private static final Duration WITHIN = Duration.ofSeconds(20);

  @TempDir Path dir;

  /** What the engine gives a link, with settings read afresh on each call, as the engine's do. */
  private final class Engine implements EngineSideHost.View {
    final AtomicReference<BridgePairing> settings;
    final List<String> lines = new CopyOnWriteArrayList<>();
    final List<String> warnings = new CopyOnWriteArrayList<>();
    final Map<String, String> secrets = new TreeMap<>();
    volatile String text;
    final List<Member> inMembers = new CopyOnWriteArrayList<>();

    Engine(BridgePairing first) {
      settings = new AtomicReference<>(first);
    }

    @Override public String serviceName() { return "to-alpha"; }
    @Override public Members members() {
      return new Members() {
        @Override public long generation() { return 0; }
        @Override public List<Member> all() { return List.copyOf(inMembers); }
      };
    }
    @Override public Logger log() {
      return new Logger() {
        @Override public void debug(String message) {}
        @Override public void info(String message) { lines.add(message); }
        @Override public void warn(String message) { warnings.add(message); }
        @Override public void error(String message, Throwable cause) { warnings.add(message); }
      };
    }
    @Override public NodeMemory memory() { return NodeMemory.UNCOUNTED; }
    @Override public void statusText(String words) { text = words; }
    @Override public String serverId() { return "beta-id"; }
    @Override public String serverName() { return "beta"; }
    @Override public Message newMessage(Incoming incoming) {
      throw new IllegalStateException("no node takes messages here");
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

  private static boolean linkUp(PairingLink link) {
    try {
      return link.side().isUp();
    } catch (MemberGone e) {
      return false;
    }
  }

  private static Member bridgeIn(String id, String flow) {
    return new Member() {
      @Override public String nodeId() { return id; }
      @Override public String name() { return id; }
      @Override public String namespaceId() { return "ns"; }
      @Override public String flowName() { return flow; }
      @Override public String type() { return "bridge-in"; }
      @Override public boolean enabled() { return true; }
      @Override public tools.jackson.databind.JsonNode shown() {
        return tools.jackson.databind.json.JsonMapper.builder().build()
            .readTree("{\"name\": \"" + id + "\"}");
      }
      @Override public void serve(tools.jackson.databind.JsonNode request, Duration deadline,
          com.modcron.node.HeldCaller caller) {}
    };
  }

  private StandInServer listeningAlpha() throws Exception {
    StandInServer alpha = new StandInServer("alpha", dir.resolve("alpha"));
    alpha.pairing("to-beta", TwoServers.listening("beta", null));
    alpha.start();
    alpha.redeployPairing("to-beta", TwoServers.listening("beta", alpha.address("beta")));
    return alpha;
  }

  @Test
  void deployedBeforeTheCodeItWaitsInWordsThenConnectsWithoutAReset() throws Exception {
    try (StandInServer alpha = listeningAlpha()) {
      Engine engine = new Engine(TwoServers.connecting(null));
      PairingLink link = new PairingLink(Duration.ofMillis(20), Duration.ofMillis(200));
      link.begin(engine, engine.settings::get);
      try {
        assertThat(engine.text).isEqualTo(PairingLink.NOT_PAIRED);
        assertThat(link.state().state()).isEqualTo("unpaired");
        assertThatThrownBy(link::side).isInstanceOf(MemberGone.class);

        Thread.sleep(800);
        assertThat(link.state().state()).isEqualTo("unpaired");
        assertThat(engine.warnings).isEmpty();

        engine.settings.set(TwoServers.connecting(alpha.side("to-beta").makeCode().text()));
        await(() -> TwoServers.up(alpha, "to-beta") && linkUp(link), WITHIN,
            "connected on its own: " + engine.text + " " + engine.warnings);
        await(() -> "up".equals(link.state().state())
            && String.valueOf(engine.text).startsWith("Up: "), WITHIN, "up in the status");
        assertThat(engine.warnings).isEmpty();
      } finally {
        link.stop();
      }
    }
  }

  @Test
  void aPairingWithItsCodeStartsAtOnceAsBefore() throws Exception {
    try (StandInServer alpha = listeningAlpha()) {
      Engine engine = new Engine(TwoServers.connecting(alpha.side("to-beta").makeCode().text()));
      PairingLink link = new PairingLink(Duration.ofMillis(20), Duration.ofMillis(200));
      link.begin(engine, engine.settings::get);
      try {
        assertThat(link.side()).isNotNull();
        await(() -> linkUp(link), WITHIN, "up: " + engine.text);
      } finally {
        link.stop();
      }
    }
  }

  @Test
  void aCodeThatCannotBeReadIsSaidInWordsAndAGoodOneThenConnects() throws Exception {
    try (StandInServer alpha = listeningAlpha()) {
      Engine engine = new Engine(TwoServers.connecting(null));
      PairingLink link = new PairingLink(Duration.ofMillis(20), Duration.ofMillis(100));
      link.begin(engine, engine.settings::get);
      try {
        engine.settings.set(TwoServers.connecting("mcb1:not-a-code"));
        await(() -> String.valueOf(engine.text).startsWith("Cannot pair yet: "), WITHIN,
            "the problem in words");
        Thread.sleep(400);
        assertThat(engine.warnings).hasSize(1);

        engine.settings.set(TwoServers.connecting(alpha.side("to-beta").makeCode().text()));
        await(() -> linkUp(link), WITHIN, "connected: " + engine.text);
      } finally {
        link.stop();
      }
    }
  }

  @Test
  void stoppedWhileWaitingItNeverStartsAndLeavesNothingRunning() throws Exception {
    try (StandInServer alpha = listeningAlpha()) {
      Engine engine = new Engine(TwoServers.connecting(null));
      PairingLink link = new PairingLink(Duration.ofMillis(20), Duration.ofMillis(100));
      link.begin(engine, engine.settings::get);
      link.stop();
      engine.settings.set(TwoServers.connecting(alpha.side("to-beta").makeCode().text()));
      Thread.sleep(600);
      assertThat(link.state()).isNull();
      assertThatThrownBy(link::side).isInstanceOf(MemberGone.class);
      assertThat(TwoServers.up(alpha, "to-beta")).isFalse();
      assertThat(Thread.getAllStackTraces().keySet())
          .noneMatch(t -> t.getName().equals("bridge-wait-to-alpha") && t.isAlive());
    }
  }

  @Test
  void twoFlowsOnOnePairingDeployedThenTheCodeConnectsWhateverIsResetMeanwhile() throws Exception {
    try (StandInServer alpha = listeningAlpha()) {
      Engine engine = new Engine(TwoServers.connecting(null));
      engine.inMembers.add(bridgeIn("a-in", "flow-a"));
      engine.inMembers.add(bridgeIn("b-in", "flow-b"));
      PairingLink link = new PairingLink(Duration.ofMillis(20), Duration.ofMillis(200));
      link.begin(engine, engine.settings::get);
      try {
        Thread.sleep(300);
        // flow A is deployed again, then flow B's node is: the members change under the link
        engine.inMembers.remove(0);
        engine.inMembers.add(bridgeIn("a-in", "flow-a"));
        engine.inMembers.remove(0);
        engine.inMembers.add(bridgeIn("b-in", "flow-b"));
        assertThat(link.state().state()).isEqualTo("unpaired");

        engine.settings.set(TwoServers.connecting(alpha.side("to-beta").makeCode().text()));
        await(() -> linkUp(link), WITHIN, "connected: " + engine.text + " " + engine.warnings);
        await(() -> TwoServers.up(alpha, "to-beta"), WITHIN, "the other side sees it up");
        assertThat(engine.warnings).isEmpty();
      } finally {
        link.stop();
      }
    }
  }

  @Test
  void noCodeAndNoAddressYetIsNotAProblemInTheDraftCheckButABadAddressIs() {
    assertThat(TwoServers.connecting(null).problems()).isEmpty();
    assertThat(new BridgePairing(com.modcron.node.ServiceRole.CONNECT, null, null,
        "http://x", null, null, 64, 4).problems()).hasSize(1);
  }
}
