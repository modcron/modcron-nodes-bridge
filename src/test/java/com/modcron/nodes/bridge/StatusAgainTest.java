// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.bridge;

import static com.modcron.nodes.bridge.TwoServers.await;
import static org.assertj.core.api.Assertions.assertThat;

import com.modcron.bridge.protocol.session.Dialler;
import com.modcron.node.Incoming;
import com.modcron.node.Logger;
import com.modcron.node.Member;
import com.modcron.node.MemberGone;
import com.modcron.node.Members;
import com.modcron.node.Message;
import com.modcron.node.NodeError;
import com.modcron.node.NodeMemory;
import com.modcron.node.Overloaded;
import com.modcron.node.OwnSecrets;
import com.modcron.nodes.bridge.standin.StandInMessage;
import com.modcron.nodes.bridge.standin.StandInServer;
import java.nio.file.Path;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.TreeMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import tools.jackson.databind.JsonNode;

/**
 * A state a Bridge Status node does not take now (the server busy) is offered again until it
 * takes it, the latest only; a real failure is said and not tried again.
 */
class StatusAgainTest {
  private static final Duration WITHIN = Duration.ofSeconds(20);

  @TempDir Path dir;

  /** What the engine gives a link, with one Bridge Status among its members. */
  private final class Engine implements EngineSideHost.View {
    final BridgePairing settings;
    final List<String> infos = new CopyOnWriteArrayList<>();
    final List<String> warnings = new CopyOnWriteArrayList<>();
    final Map<String, String> secrets = new TreeMap<>();
    final List<Member> members = new CopyOnWriteArrayList<>();
    volatile String text;

    Engine(BridgePairing settings) {
      this.settings = settings;
    }

    @Override public String serviceName() { return "to-alpha"; }
    @Override public Members members() {
      return new Members() {
        @Override public long generation() { return 0; }
        @Override public List<Member> all() { return List.copyOf(members); }
      };
    }
    @Override public Logger log() {
      return new Logger() {
        @Override public void debug(String message) {}
        @Override public void info(String message) { infos.add(message); }
        @Override public void warn(String message) { warnings.add(message); }
        @Override public void error(String message, Throwable cause) { warnings.add(message); }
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

  /** A Bridge Status node that refuses as told, and keeps the states it took. */
  private static final class Watcher implements Member {
    final AtomicBoolean busy = new AtomicBoolean(true);
    final AtomicBoolean broken = new AtomicBoolean();
    final AtomicInteger tries = new AtomicInteger();
    final List<String> taken = new CopyOnWriteArrayList<>();
    final List<String> refused = new CopyOnWriteArrayList<>();

    @Override public String nodeId() { return "w1"; }
    @Override public String name() { return "investor-site status"; }
    @Override public String namespaceId() { return "ns"; }
    @Override public String flowName() { return "flow-a"; }
    @Override public String type() { return "bridge-status"; }
    @Override public boolean enabled() { return true; }
    @Override public JsonNode shown() {
      return tools.jackson.databind.json.JsonMapper.builder().build().readTree("{}");
    }
    @Override public void serve(JsonNode request, Duration deadline,
        com.modcron.node.HeldCaller caller) {}
    @Override public void emit(Message message) throws NodeError {
      tries.incrementAndGet();
      if (broken.get()) {
        throw new NodeError("the node's type failed");
      }
      if (busy.get()) {
        refused.add(message.payload().get("state").asString());
        throw new Overloaded("the server holds as many message bytes as its memory allows");
      }
      taken.add(message.payload().get("state").asString());
    }
  }

  private static boolean linkUp(PairingLink link) {
    try {
      return link.side().isUp();
    } catch (MemberGone e) {
      return false;
    }
  }

  private StandInServer listeningAlpha() throws Exception {
    StandInServer alpha = new StandInServer("alpha", dir.resolve("alpha"));
    alpha.pairing("to-beta", TwoServers.listening("beta", null));
    alpha.start();
    alpha.redeployPairing("to-beta", TwoServers.listening("beta", alpha.address("beta")));
    return alpha;
  }

  private static long refusalsSaid(Engine engine) {
    return engine.warnings.stream().filter(w -> w.startsWith(
        "Bridge Status 'investor-site status' did not take the state: ")).count();
  }

  @Test
  void aStateRefusedWhileTheServerIsBusyIsOfferedAgainUntilTakenTheLatestOnly() throws Exception {
    try (StandInServer alpha = listeningAlpha()) {
      Engine engine = new Engine(TwoServers.connecting(alpha.side("to-beta").makeCode().text()));
      Watcher watcher = new Watcher();
      engine.members.add(watcher);
      PairingLink link = new PairingLink(Duration.ofMillis(20), Duration.ofMillis(200));
      link.begin(engine, () -> engine.settings);
      try {
        await(() -> linkUp(link), WITHIN, "up: " + engine.text);
        await(() -> watcher.tries.get() >= 1, WITHIN, "a state was sent to the watcher");
        // refused for a few ticks: said once, not once a second
        int before = watcher.tries.get();
        await(() -> watcher.tries.get() >= before + 2, WITHIN, "offered again every second");
        assertThat(watcher.taken).isEmpty();
        assertThat(refusalsSaid(engine)).isEqualTo(1);
        assertThat(engine.warnings.getFirst()).isEqualTo("Bridge Status 'investor-site status'"
            + " did not take the state: the server holds as many message bytes as its memory"
            + " allows; it is offered again every second until it takes it");

        watcher.busy.set(false);
        await(() -> !watcher.taken.isEmpty(), WITHIN, "taken once the server has room");
        // said after the node took it
        await(() -> engine.infos.stream().anyMatch(i -> i.contains("took the state")), WITHIN,
            "the take said");
        Thread.sleep(1500);
        // the latest only, once: no state from before, nothing again after
        assertThat(watcher.taken).containsExactly("up");
        assertThat(engine.infos).containsOnlyOnce("Bridge Status 'investor-site status' took the"
            + " state, after it was refused");
        assertThat(refusalsSaid(engine)).isEqualTo(1);
      } finally {
        link.stop();
      }
    }
  }

  @Test
  void manyStatesWhileRefusedAreSaidOnceAndTakenOnceTheLatestOnly() throws Exception {
    try (StandInServer alpha = listeningAlpha()) {
      Engine engine = new Engine(TwoServers.connecting(alpha.side("to-beta").makeCode().text()));
      Watcher watcher = new Watcher();
      engine.members.add(watcher);
      PairingLink link = new PairingLink(Duration.ofMillis(20), Duration.ofMillis(200));
      link.begin(engine, () -> engine.settings);
      try {
        await(() -> linkUp(link), WITHIN, "up: " + engine.text);
        // a chatty other side: down and up again, three times, all while the server is busy;
        // each down is awaited as the state the watcher was offered, not by looking at the link,
        // which may be down for less time than a look takes and up again before the next one
        for (int i = 0; i < 3; i++) {
          int downs = wentDown(watcher.refused);
          alpha.redeployPairing("to-beta", TwoServers.listening("beta", alpha.address("beta")));
          await(() -> wentDown(watcher.refused) > downs, WITHIN,
              "down offered after the other side restarted: " + watcher.refused);
          await(() -> linkUp(link), WITHIN, "up again: " + engine.text);
        }
        await(() -> changes(watcher.refused) >= 6, WITHIN,
            "every change was offered: " + watcher.refused);
        assertThat(refusalsSaid(engine)).isEqualTo(1);

        watcher.busy.set(false);
        await(() -> !watcher.taken.isEmpty(), WITHIN, "taken once the server has room");
        // said after the node took it
        await(() -> engine.infos.stream().anyMatch(i -> i.contains("took the state")), WITHIN,
            "the take said");
        Thread.sleep(1500);
        assertThat(watcher.taken).containsExactly("up");
        assertThat(engine.infos).containsOnlyOnce("Bridge Status 'investor-site status' took the"
            + " state, after it was refused");
        assertThat(refusalsSaid(engine)).isEqualTo(1);
      } finally {
        link.stop();
      }
    }
  }

  /** {@return how many times the list goes from another state to down} */
  private static int wentDown(List<String> states) {
    int downs = 0;
    for (int i = 0; i < states.size(); i++) {
      if (states.get(i).equals("down") && (i == 0 || !states.get(i - 1).equals("down"))) {
        downs++;
      }
    }
    return downs;
  }

  /** {@return how many times a state was offered, once no offer came for longer than a tick} */
  private static int steady(AtomicInteger tries) throws InterruptedException {
    long end = System.nanoTime() + WITHIN.toNanos();
    int seen = tries.get();
    while (true) {
      Thread.sleep(1500); // longer than the one-second tick that offers a state again
      int now = tries.get();
      if (now == seen) {
        return now;
      }
      if (System.nanoTime() > end) {
        throw new AssertionError("not within " + WITHIN + ": the offers did not stop; " + now + " so far");
      }
      seen = now;
    }
  }

  /** {@return how many times the state word changed along the list} */
  private static int changes(List<String> states) {
    int changes = 0;
    for (int i = 1; i < states.size(); i++) {
      if (!states.get(i).equals(states.get(i - 1))) {
        changes++;
      }
    }
    return changes;
  }

  @Test
  void aWatcherGoneFromTheMembersDropsItsRefusedState() throws Exception {
    try (StandInServer alpha = listeningAlpha()) {
      Engine engine = new Engine(TwoServers.connecting(alpha.side("to-beta").makeCode().text()));
      Watcher watcher = new Watcher();
      engine.members.add(watcher);
      PairingLink link = new PairingLink(Duration.ofMillis(20), Duration.ofMillis(200));
      link.begin(engine, () -> engine.settings);
      try {
        await(() -> linkUp(link), WITHIN, "up: " + engine.text);
        await(() -> watcher.tries.get() >= 2, WITHIN, "refused and offered again");
        engine.members.clear();
        // a tick that had already read the members may still offer it once
        int after = steady(watcher.tries);
        Thread.sleep(2500);
        assertThat(watcher.tries.get()).isEqualTo(after);
        assertThat(watcher.taken).isEmpty();
      } finally {
        link.stop();
      }
    }
  }

  @Test
  void aStateTheNodeFailsToTakeIsSaidEachTimeAndNotTriedAgain() throws Exception {
    try (StandInServer alpha = listeningAlpha()) {
      Engine engine = new Engine(TwoServers.connecting(alpha.side("to-beta").makeCode().text()));
      Watcher watcher = new Watcher();
      watcher.broken.set(true);
      engine.members.add(watcher);
      PairingLink link = new PairingLink(Duration.ofMillis(20), Duration.ofMillis(200));
      link.begin(engine, () -> engine.settings);
      try {
        await(() -> linkUp(link), WITHIN, "up: " + engine.text);
        await(() -> watcher.tries.get() >= 1, WITHIN, "a state was sent to the watcher");
        int after = steady(watcher.tries);
        Thread.sleep(2500);
        assertThat(watcher.tries.get()).isEqualTo(after);
        assertThat(refusalsSaid(engine)).isEqualTo(after);
        assertThat(engine.warnings).allMatch(w -> w.equals("Bridge Status 'investor-site status'"
            + " did not take the state: the node's type failed"));
        assertThat(engine.infos).noneMatch(i -> i.contains("took the state"));
      } finally {
        link.stop();
      }
    }
  }
}
