// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.bridge;

import static com.modcron.nodes.bridge.TwoServers.await;
import static com.modcron.nodes.bridge.TwoServers.json;
import static org.assertj.core.api.Assertions.assertThat;

import com.modcron.bridge.protocol.session.Dialler;
import com.modcron.node.Incoming;
import com.modcron.node.Logger;
import com.modcron.node.Member;
import com.modcron.node.MemberGone;
import com.modcron.node.Members;
import com.modcron.node.Message;
import com.modcron.node.NodeMemory;
import com.modcron.node.OwnSecrets;
import com.modcron.nodes.bridge.standin.StandInNode;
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

/**
 * Two points from a two-server run: pairing again after an Unpair, and a Bridge In added while the
 * pairing is up.
 */
class PairAgainAndLateBridgeInTest {
  private static final Duration WITHIN = Duration.ofSeconds(20);

  @TempDir Path dir;

  /**
   * What the engine gives a link: settings read afresh on each call, a pasted code merged in from
   * the service's secrets, and no restart when only a secret changes (as the engine's).
   */
  private final class Engine implements EngineSideHost.View {
    final AtomicReference<BridgePairing> settings;
    final List<String> warnings = new CopyOnWriteArrayList<>();
    final Map<String, String> secrets = new TreeMap<>();
    volatile String text;

    Engine(BridgePairing first) {
      settings = new AtomicReference<>(first);
    }

    @Override public String serviceName() { return "to-alpha"; }
    @Override public Members members() {
      return new Members() {
        @Override public long generation() { return 0; }
        @Override public List<Member> all() { return List.of(); }
      };
    }
    @Override public Logger log() {
      return new Logger() {
        @Override public void debug(String message) {}
        @Override public void info(String message) {}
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

  private StandInServer listeningAlpha() throws Exception {
    StandInServer alpha = new StandInServer("alpha", dir.resolve("alpha"));
    alpha.pairing("to-beta", TwoServers.listening("beta", null));
    alpha.start();
    alpha.redeployPairing("to-beta", TwoServers.listening("beta", alpha.address("beta")));
    return alpha;
  }

  /** Point 1: the listening side unpairs, makes a new code, the code is pasted on the link. */
  @Test
  void aNewCodePastedAfterTheListeningSideUnpairedConnectsWithoutARestart() throws Exception {
    try (StandInServer alpha = listeningAlpha()) {
      Engine engine = new Engine(TwoServers.connecting(alpha.side("to-beta").makeCode().text()));
      PairingLink link = new PairingLink(Duration.ofMillis(20), Duration.ofMillis(200));
      link.begin(engine, engine.settings::get);
      try {
        await(() -> linkUp(link) && TwoServers.up(alpha, "to-beta"), WITHIN, "first pairing up");

        alpha.side("to-beta").unpair();
        await(() -> !linkUp(link), WITHIN, "the link is down after the Unpair");
        Thread.sleep(1500);

        // a new code on the listening side, pasted on the connecting side (a secret: no restart)
        engine.settings.set(TwoServers.connecting(alpha.side("to-beta").makeCode().text()));
        try {
          await(() -> linkUp(link) && TwoServers.up(alpha, "to-beta"), WITHIN, "paired again");
        } catch (AssertionError e) {
          throw new AssertionError(e.getMessage() + ": link '" + engine.text + "', alpha '"
              + alpha.statusText("to-beta") + "', link's warnings " + engine.warnings, e);
        }
      } finally {
        link.stop();
      }
    }
  }

  /** Point 1, the same with a restart of the link after the paste: the way that works today. */
  @Test
  void aNewCodePastedAfterAnUnpairConnectsOnceTheLinkIsStartedAgain() throws Exception {
    try (StandInServer alpha = listeningAlpha()) {
      Engine engine = new Engine(TwoServers.connecting(alpha.side("to-beta").makeCode().text()));
      PairingLink link = new PairingLink(Duration.ofMillis(20), Duration.ofMillis(200));
      link.begin(engine, engine.settings::get);
      await(() -> linkUp(link) && TwoServers.up(alpha, "to-beta"), WITHIN, "first pairing up");
      alpha.side("to-beta").unpair();
      await(() -> !linkUp(link), WITHIN, "the link is down after the Unpair");
      engine.settings.set(TwoServers.connecting(alpha.side("to-beta").makeCode().text()));
      link.stop();

      PairingLink again = new PairingLink(Duration.ofMillis(20), Duration.ofMillis(200));
      again.begin(engine, engine.settings::get);
      try {
        await(() -> linkUp(again) && TwoServers.up(alpha, "to-beta"), WITHIN,
            "paired again after a restart: link '" + engine.text + "', alpha '"
                + alpha.statusText("to-beta") + "'");
      } finally {
        again.stop();
      }
    }
  }

  /**
   * Point 1 on the stand-in: what was sent while unpaired waits, and goes on the pairing a new
   * pasted code makes, with no restart of the pairing.
   */
  @Test
  void whatWaitedWhileUnpairedGoesOnThePairingANewPastedCodeMakes() throws Exception {
    try (TwoServers s = new TwoServers(dir)) {
      s.alpha.in("a-in", new BridgeIn.Config("to-beta", "orders", null, null, null), (m, r) -> {});
      StandInNode<?> out = s.beta.out("b-out", new BridgeOut.Config("to-alpha", "orders", null,
          null));
      s.pairAndStart();
      com.modcron.nodes.bridge.side.Side running = s.beta.side("to-alpha");

      s.alpha.side("to-beta").unpair();
      await(() -> running.status().state()
          == com.modcron.nodes.bridge.side.Status.State.UNPAIRED, WITHIN, "beta unpaired too");
      for (int i = 0; i < 5; i++) {
        out.send(json("{\"n\": " + i + "}"));
      }
      Thread.sleep(1500);
      assertThat(s.alpha.arrived()).isEmpty();
      assertThat(out.errors()).isEmpty();
      assertThat(out.inboxSize()).isEqualTo(5);

      s.beta.pasteCode("to-alpha", s.alpha.side("to-beta").makeCode().text());
      try {
        await(() -> TwoServers.up(s.alpha, "to-beta") && TwoServers.up(s.beta, "to-alpha"),
            WITHIN, "paired again");
      } catch (AssertionError e) {
        throw new AssertionError(e.getMessage() + ": beta '" + s.beta.statusText("to-alpha")
            + "', alpha '" + s.alpha.statusText("to-beta") + "'", e);
      }
      await(() -> s.alpha.arrived().size() == 5 && out.inboxSize() == 0, WITHIN,
          "what waited arrived once each");
      assertThat(s.alpha.arrived().stream().map(a -> a.message().payload().get("n").asInt())
          .toList()).containsExactly(0, 1, 2, 3, 4);
      assertThat(out.errors()).isEmpty();
      // paired again in place: the same running side, not a restart
      assertThat(s.beta.side("to-alpha")).isSameAs(running);

      // started again afterwards (the code stays in the settings): paired with the kept keys,
      // no new key pair and no new code
      String ownKey = s.beta.secret("to-alpha", "own-key");
      int accepted = s.alpha.accepted();
      s.beta.stopPairing("to-alpha");
      s.beta.startPairing("to-alpha");
      await(() -> s.alpha.accepted() > accepted && TwoServers.up(s.alpha, "to-beta")
          && TwoServers.up(s.beta, "to-alpha"), WITHIN, "up again after a restart");
      assertThat(s.beta.secret("to-alpha", "own-key")).isEqualTo(ownKey);
      out.send(json("{\"n\": 5}"));
      await(() -> s.alpha.arrived().size() == 6, WITHIN, "delivers after the restart");
    }
  }

  /** Point 1: the code a pairing started with stays in its settings, and never pairs it again. */
  @Test
  void theCodeAPairingStartedWithNeverPairsItAgain() throws Exception {
    try (TwoServers s = new TwoServers(dir)) {
      s.alpha.in("a-in", new BridgeIn.Config("to-beta", "orders", null, null, null), (m, r) -> {});
      StandInNode<?> out = s.beta.out("b-out", new BridgeOut.Config("to-alpha", "orders", null,
          null));
      s.pairAndStart();
      int accepted = s.alpha.accepted();

      Thread.sleep(2500);
      // the same code read again, also with other spaces around it
      s.beta.pasteCode("to-alpha", "  " + s.code + "\n");
      Thread.sleep(2500);
      // no code (a secret deleted) does not end the pairing either
      s.beta.pasteCode("to-alpha", null);
      Thread.sleep(2500);

      assertThat(s.alpha.accepted()).isEqualTo(accepted);
      assertThat(TwoServers.up(s.beta, "to-alpha")).isTrue();
      assertThat(s.beta.side("to-alpha").isPaired()).isTrue();
      assertThat(s.beta.logLines()).noneMatch(l -> l.contains("pairing again"));
      out.send(json("{\"n\": 1}"));
      await(() -> s.alpha.arrived().size() == 1, WITHIN, "still delivers");
    }
  }

  /** Point 1: a pasted code that cannot be read is said once, and the pairing stays as it was. */
  @Test
  void aPastedCodeThatCannotBeReadIsSaidOnceAndThePairingStays() throws Exception {
    try (TwoServers s = new TwoServers(dir)) {
      s.alpha.in("a-in", new BridgeIn.Config("to-beta", "orders", null, null, null), (m, r) -> {});
      StandInNode<?> out = s.beta.out("b-out", new BridgeOut.Config("to-alpha", "orders", null,
          null));
      s.pairAndStart();
      int accepted = s.alpha.accepted();

      s.beta.pasteCode("to-alpha", "not-a-code");
      // read by the side's next look at its settings; then a few looks more: still said once
      await(() -> s.beta.logLines().stream().anyMatch(l -> l.contains("pasted pairing code")),
          WITHIN, "the pasted code said in the log");
      Thread.sleep(3500);
      assertThat(s.beta.logLines().stream().filter(l -> l.contains("pasted pairing code")))
          .containsExactly("pairing to-alpha warn: The pasted pairing code cannot be used: This is not a"
              + " Modcron Bridge pairing code (it should start with \"mcb1:\"). Paste it again,"
              + " whole. The pairing stays as it was.");
      assertThat(s.alpha.accepted()).isEqualTo(accepted);
      assertThat(TwoServers.up(s.beta, "to-alpha")).isTrue();
      assertThat(s.beta.side("to-alpha").isPaired()).isTrue();
      out.send(json("{\"n\": 1}"));
      await(() -> s.alpha.arrived().size() == 1, WITHIN, "still delivers");

      // a good code then pairs again
      s.beta.pasteCode("to-alpha", s.alpha.side("to-beta").makeCode().text());
      await(() -> s.alpha.accepted() > accepted && TwoServers.up(s.alpha, "to-beta")
          && TwoServers.up(s.beta, "to-alpha"), WITHIN, "paired again on the good code");
    }
  }

  /** Point 1: a new code pasted while paired and up ends the earlier pairing and pairs again. */
  @Test
  void aNewCodePastedWhileUpPairsAgain() throws Exception {
    try (TwoServers s = new TwoServers(dir)) {
      s.pairAndStart();
      int accepted = s.alpha.accepted();
      s.beta.pasteCode("to-alpha", s.alpha.side("to-beta").makeCode().text());
      await(() -> s.alpha.accepted() > accepted && TwoServers.up(s.alpha, "to-beta")
          && TwoServers.up(s.beta, "to-alpha"), WITHIN, "paired again on the new code");
    }
  }

  /** Point 2: a Bridge In added on the listening side while the pairing is up. */
  @Test
  void aBridgeInAddedWhileUpTakesMessages() throws Exception {
    try (TwoServers s = new TwoServers(dir)) {
      s.alpha.in("a-in", new BridgeIn.Config("to-beta", "plain", null, null, null), (m, r) -> {});
      StandInNode<?> toPlain = s.beta.out("b-plain",
          new BridgeOut.Config("to-alpha", "plain", null, null));
      StandInNode<?> toLate = s.beta.out("b-late",
          new BridgeOut.Config("to-alpha", "late", null, null));
      s.pairAndStart();
      await(() -> TwoServers.side(s.beta, "to-alpha").lastOffers() != null, WITHIN, "offers");

      // added by a deploy while up: the engine moves the members' generation, nothing else
      s.alpha.in("a-late", new BridgeIn.Config("to-beta", "late", null, null, null),
          (m, r) -> {});
      await(() -> TwoServers.side(s.beta, "to-alpha").lastOffers().takes("late"), WITHIN,
          "the late Bridge In offered");

      toPlain.send(json("{\"n\": 1}"));
      toLate.send(json("{\"n\": 2}"));
      try {
        await(() -> s.alpha.arrived().size() == 2, Duration.ofSeconds(10), "both arrived");
      } catch (AssertionError e) {
        throw new AssertionError(e.getMessage() + "; arrived at: "
            + s.alpha.arrived().stream().map(StandInServer.Arrived::nodeId).toList()
            + "; late's errors: " + toLate.errors().stream().map(x -> x.what()).toList()
            + ", in its inbox: " + toLate.inboxSize() + "; beta's counts: "
            + TwoServers.side(s.beta, "to-alpha").counts() + "; beta's last offers: "
            + TwoServers.side(s.beta, "to-alpha").lastOffers(), e);
      }
    }
  }

  /** Point 2: a Bridge In removed while up is no longer offered; the others still take. */
  @Test
  void aBridgeInRemovedWhileUpIsNoLongerOffered() throws Exception {
    try (TwoServers s = new TwoServers(dir)) {
      s.alpha.in("a-in", new BridgeIn.Config("to-beta", "plain", null, null, null), (m, r) -> {});
      s.alpha.in("a-gone", new BridgeIn.Config("to-beta", "gone", null, null, null),
          (m, r) -> {});
      StandInNode<?> toPlain = s.beta.out("b-plain",
          new BridgeOut.Config("to-alpha", "plain", null, null));
      StandInNode<?> toGone = s.beta.out("b-gone",
          new BridgeOut.Config("to-alpha", "gone", null, null));
      s.pairAndStart();
      await(() -> TwoServers.side(s.beta, "to-alpha").choices("to").size() == 2, WITHIN,
          "both offered");

      s.alpha.removeIn("a-gone");
      await(() -> TwoServers.side(s.beta, "to-alpha").choices("to").stream()
          .map(c -> c.value()).toList().equals(List.of("plain")), Duration.ofSeconds(5),
          "only plain offered");

      toGone.send(json("{\"n\": 1}"));
      toPlain.send(json("{\"n\": 2}"));
      await(() -> toGone.errors().size() == 1 && s.alpha.arrived().size() == 1, WITHIN,
          "gone refused in words, plain taken");
      assertThat(toGone.errors().getFirst().what()).isEqualTo("alpha has nothing that takes 'gone'");
      assertThat(s.alpha.arrived().getFirst().nodeId()).isEqualTo("a-in");
    }
  }

  /** A Bridge In switched off while up stays offered: what is sent to it waits, then arrives. */
  @Test
  void aBridgeInSwitchedOffWhileUpStaysOfferedAndWhatWaitsArrivesWhenOn() throws Exception {
    try (TwoServers s = new TwoServers(dir)) {
      s.alpha.in("a-in", new BridgeIn.Config("to-beta", "plain", null, null, null), (m, r) -> {});
      StandInNode<?> out = s.beta.out("b-out", new BridgeOut.Config("to-alpha", "plain", null,
          null));
      s.pairAndStart();
      await(() -> TwoServers.side(s.beta, "to-alpha").lastOffers() != null, WITHIN, "offers");

      s.alpha.disable("a-in", true);
      Thread.sleep(3000);
      assertThat(TwoServers.side(s.beta, "to-alpha").lastOffers().takes("plain")).isTrue();
      for (int i = 0; i < 10; i++) {
        out.send(json("{\"n\": " + i + "}"));
      }
      Thread.sleep(3000);
      assertThat(out.errors()).isEmpty();
      assertThat(s.alpha.arrived()).isEmpty();
      assertThat(out.inboxSize()).isEqualTo(10);

      s.alpha.disable("a-in", false);
      await(() -> s.alpha.arrived().size() == 10 && out.inboxSize() == 0, WITHIN,
          "all 10 once switched on");
      assertThat(out.errors()).isEmpty();
    }
  }
}
