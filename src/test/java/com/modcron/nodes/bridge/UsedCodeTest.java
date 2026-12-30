// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.bridge;

import static com.modcron.nodes.bridge.TwoServers.await;
import static org.assertj.core.api.Assertions.assertThat;

import com.modcron.bridge.protocol.pairing.PairingCode;
import com.modcron.bridge.protocol.session.Timing;
import com.modcron.node.ServiceRole;
import com.modcron.nodes.bridge.standin.StandInNode;
import com.modcron.nodes.bridge.standin.StandInServer;
import com.modcron.nodes.bridge.standin.TestApp;
import java.net.URI;
import java.nio.file.Path;
import java.time.Duration;
import java.time.LocalDate;
import java.time.ZoneOffset;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** A used or expired pairing code is refused in words, on the side that pasted it. */
class UsedCodeTest {
  static final Timing FAST = new Timing(Duration.ofMillis(200), Duration.ofMillis(800));

  private static final String TIME = "[0-9]{2}:[0-9]{2} UTC";

  private static final String DATED = "[0-9]{4}-[0-9]{2}-[0-9]{2} [0-9]{2}:[0-9]{2} UTC";

  static final String USED = "This pairing code was already used or has expired (a code is valid for 10 minutes, once): "
      + "make a new one on '%s' and paste it again.";

  static final String BRIEF =
      "Pairing code already used or expired: make a new one on 'test-app' and paste it again";

  /**
   * {@return the words, as a pattern, for a code whose own time has passed, known without asking
   * the other side: times alone when it ran out on the day it is now by the server's clock, dates
   * when on another day}
   */
  private static String expired(String code, StandInServer server) {
    String time = sameDay(code, server) ? TIME : DATED;
    return "This pairing code expired at " + time + " by this server's clock \\(now " + time
        + "\\); make a new code on 'test-app', or check this server's clock\\.";
  }

  /** {@return the short words of the same for a status line, as a pattern} */
  private static String expiredBrief(String code, StandInServer server) {
    String time = sameDay(code, server) ? TIME : DATED;
    // with dates the line leaves out whose clock, to stay whole
    String whose = sameDay(code, server) ? " by this server's clock" : "";
    return "Pairing code expired at " + time + whose + " \\(now " + time
        + "\\): new code, or check the clock";
  }

  private static boolean sameDay(String code, StandInServer server) {
    return LocalDate.ofInstant(PairingCode.parse(code).expires(), ZoneOffset.UTC)
        .equals(LocalDate.ofInstant(server.clock().instant(), ZoneOffset.UTC));
  }

  @TempDir Path dir;

  @Test
  void aUsedCodeMadeInTheAppAndPastedAgainInModcronIsSaidInTheStatusAndOneStatusNode() throws Exception {
    try (TestApp app = new TestApp(dir.resolve("app"), FAST);
        StandInServer first = new StandInServer("modcron", dir.resolve("first"));
        StandInServer second = new StandInServer("modcron-b", dir.resolve("second"))) {
      app.start();
      String code = app.pairingCode(URI.create("ws://127.0.0.1:" + app.port() + "/modcron-bridge"));
      first.tune(t -> t.times(FAST, Duration.ofMillis(50), Duration.ofMillis(100)));
      first.pairing("app", TwoServers.connecting(code));
      first.start();
      await(() -> TwoServers.up(first, "app") && app.bridge().status().isUp(), Duration.ofSeconds(20),
          "paired and up");

      second.tune(t -> t.times(FAST, Duration.ofMillis(50), Duration.ofMillis(100)));
      second.pairing("app", TwoServers.connecting(code));
      StandInNode<?> out = second.out("out", new BridgeOut.Config("app", "signup", null, null));
      second.status("status", new BridgeStatus.Config("app"));
      second.start();
      await(() -> String.valueOf(second.statusText("app")).equals(BRIEF), Duration.ofSeconds(20),
          "the refusal in the pairing's line, not 'not paired': " + second.statusText("app"));
      // several retries later it is still one status and no alarm
      Thread.sleep(2_000);
      assertThat(second.statuses().stream()
          .filter(s -> s.message().payload().path("reason").asString("").equals(
              USED.formatted("test-app"))).count()).isEqualTo(1);
      assertThat(second.logLines()).anyMatch(line -> line.contains(USED.formatted("test-app")));
      assertThat(out.alarm()).isNull();
      assertThat(TwoServers.up(first, "app")).isTrue();
      assertThat(app.bridge().status().isUp()).isTrue();
    }
  }

  @Test
  void aCodeMadeInModcronThatRanOutIsSaidInTheAppsStatusAndNotAsAKeyThatIsUnknown() throws Exception {
    try (TestApp app = new TestApp(dir.resolve("app"), FAST);
        StandInServer server = new StandInServer("modcron", dir.resolve("server"))) {
      app.start();
      server.tune(t -> t.times(FAST, Duration.ofMillis(50), Duration.ofMillis(100)));
      server.pairing("app", new BridgePairing(ServiceRole.CONNECT, null, null,
          "ws://127.0.0.1:" + app.port() + "/modcron-bridge", null, null, 64, 4));
      server.start();
      String code = server.side("app").makeCode().text();
      server.clock().advance(Duration.ofMinutes(11));
      app.bridge().pairWith(code);
      String words = USED.formatted("modcron");
      await(() -> words.equals(app.bridge().status().reason()), Duration.ofSeconds(20),
          "the app's reason: " + app.bridge().status().reason());
      assertThat(app.bridge().status().isUp()).isFalse();
    }
  }

  @Test
  void anExpiredCodePastedInModcronIsSaidAtOnceAndNothingIsDialled() throws Exception {
    try (TestApp app = new TestApp(dir.resolve("app"), FAST);
        StandInServer server = new StandInServer("modcron", dir.resolve("server"))) {
      app.start();
      String code = app.pairingCode(URI.create("ws://127.0.0.1:" + app.port() + "/modcron-bridge"));
      server.tune(t -> t.times(FAST, Duration.ofMillis(50), Duration.ofMillis(100)));
      server.pairing("app", TwoServers.connecting(code));
      server.status("status", new BridgeStatus.Config("app"));
      server.clock().advance(Duration.ofMinutes(11));
      server.start();
      // known from the code itself: said by the time the pairing has started, with no answer needed
      assertThat(server.statusText("app")).matches(expiredBrief(code, server));
      assertThat(server.statuses()).anyMatch(
          s -> s.message().payload().path("reason").asString("").matches(expired(code, server)));
      assertThat(server.logLines()).anyMatch(line -> line.matches(".*" + expired(code, server) + ".*"));
      assertThat(app.accepted()).isZero();
    }
  }

  @Test
  void anExpiredCodePastedIntoARunningPairingThatIsNotPairedIsSaidInItsStatus() throws Exception {
    try (TestApp app = new TestApp(dir.resolve("app"), FAST);
        StandInServer server = new StandInServer("modcron", dir.resolve("server"))) {
      app.start();
      URI address = URI.create("ws://127.0.0.1:" + app.port() + "/modcron-bridge");
      String code = app.pairingCode(address);
      server.tune(t -> t.times(FAST, Duration.ofMillis(50), Duration.ofMillis(100)));
      server.pairing("app", new BridgePairing(ServiceRole.CONNECT, null, null, address.toString(),
          null, null, 64, 4));
      server.start();
      server.clock().advance(Duration.ofMinutes(11));
      server.pasteCode("app", code);
      await(() -> String.valueOf(server.statusText("app")).matches(expiredBrief(code, server)),
          Duration.ofSeconds(20),
          "the expired code is said: " + server.statusText("app"));
      assertThat(server.logLines()).anyMatch(line -> line.matches(".*" + expired(code, server) + ".*"));
      assertThat(TwoServers.up(server, "app")).isFalse();
    }
  }

  @Test
  void anExpiredCodePastedOverAWorkingPairingLeavesItUp() throws Exception {
    try (TestApp app = new TestApp(dir.resolve("app"), FAST);
        TestApp other = new TestApp(dir.resolve("other"), FAST);
        StandInServer server = new StandInServer("modcron", dir.resolve("server"))) {
      app.start();
      other.start();
      server.tune(t -> t.times(FAST, Duration.ofMillis(50), Duration.ofMillis(100)));
      // no address set on the pairing: it comes from the code
      server.pairing("app", TwoServers.connecting(
          app.pairingCode(URI.create("ws://127.0.0.1:" + app.port() + "/modcron-bridge"))));
      server.start();
      await(() -> TwoServers.up(server, "app"), Duration.ofSeconds(20), "paired and up");
      String late = other.pairingCode(
          URI.create("ws://127.0.0.1:" + other.port() + "/modcron-bridge"));
      server.clock().advance(Duration.ofMinutes(11));
      server.pasteCode("app", late);
      await(() -> server.logLines().stream().anyMatch(line -> line.matches(".*" + expired(late, server) + ".*")),
          Duration.ofSeconds(20), "the expired code is said: " + server.logLines());
      assertThat(TwoServers.up(server, "app")).isTrue();
      // and after a restart, with the expired code still in the settings
      server.stopPairing("app");
      server.startPairing("app");
      await(() -> TwoServers.up(server, "app"), Duration.ofSeconds(20), "up after a restart");
      assertThat(other.accepted()).isZero();
    }
  }

  @Test
  void anExpiredCodePastedOnTheListeningSideDoesNotPair() throws Exception {
    try (StandInServer maker = new StandInServer("maker", dir.resolve("maker"));
        StandInServer listener = new StandInServer("listener", dir.resolve("listener"))) {
      maker.tune(t -> t.times(FAST, Duration.ofMillis(50), Duration.ofMillis(100)));
      listener.tune(t -> t.times(FAST, Duration.ofMillis(50), Duration.ofMillis(100)));
      listener.pairing("in", TwoServers.listening("in", null));
      listener.start();
      maker.pairing("out", new BridgePairing(ServiceRole.CONNECT, null, null,
          listener.address("in"), null, null, 64, 4));
      maker.start();
      String code = maker.side("out").makeCode().text();
      listener.clock().advance(Duration.ofMinutes(11));
      listener.redeployPairing("in", new BridgePairing(ServiceRole.LISTEN, null, "/in", null, code,
          null, 64, 4));
      assertThat(listener.statusText("in")).startsWith("Pairing code expired at ");
      await(() -> String.valueOf(maker.statusText("out")).contains("not paired"),
          Duration.ofSeconds(20), "the knock is refused: " + maker.statusText("out"));
      assertThat(TwoServers.up(listener, "in")).isFalse();
    }
  }

  @Test
  void aCodeExpiredDaysAgoByThisClockKeepsTheWayOutInTheStatusLine() throws Exception {
    try (TestApp app = new TestApp(dir.resolve("app"), FAST);
        StandInServer server = new StandInServer("modcron", dir.resolve("server"))) {
      app.start();
      String code = app.pairingCode(URI.create("ws://127.0.0.1:" + app.port() + "/modcron-bridge"));
      server.pairing("app", TwoServers.connecting(code));
      server.clock().advance(Duration.ofDays(2));
      server.start();
      assertThat(server.statusText("app")).matches("Pairing code expired at " + DATED + " \\(now "
          + DATED + "\\): new code, or check the clock");
      assertThat(server.logLines())
          .anyMatch(line -> line.matches(".*" + expired(code, server) + ".*"));
    }
  }

  @Test
  void anExpiredCodePastedWhileACodeMadeHereIsOpenLeavesThatOneToPairWith() throws Exception {
    try (TestApp app = new TestApp(dir.resolve("app"), FAST);
        TestApp other = new TestApp(dir.resolve("other"), FAST);
        StandInServer server = new StandInServer("modcron", dir.resolve("server"))) {
      app.start();
      other.start();
      server.tune(t -> t.times(FAST, Duration.ofMillis(50), Duration.ofMillis(100)));
      server.pairing("app", new BridgePairing(ServiceRole.CONNECT, null, null,
          "ws://127.0.0.1:" + app.port() + "/modcron-bridge", null, null, 64, 4));
      server.start();
      String late = other.pairingCode(
          URI.create("ws://127.0.0.1:" + other.port() + "/modcron-bridge"));
      // the other side's code has run out by this server's clock; the one made now here has not
      server.clock().advance(Duration.ofMinutes(11));
      String made = server.side("app").makeCode().text();
      server.pasteCode("app", late);
      await(() -> server.logLines().stream().anyMatch(line -> line.matches(".*" + expired(late, server) + ".*")),
          Duration.ofSeconds(20), "the expired code is said: " + server.logLines());
      assertThat(String.valueOf(server.statusText("app"))).doesNotContain("expired");
      app.bridge().pairWith(made);
      await(() -> TwoServers.up(server, "app"), Duration.ofSeconds(60),
          "paired with the code made here: " + server.statusText("app"));
    }
  }

  @Test
  void aStrangersKeyIsNotSaidToBeUsed() throws Exception {
    try (TestApp app = new TestApp(dir.resolve("app"), FAST);
        StandInServer server = new StandInServer("modcron", dir.resolve("server"))) {
      app.start();
      server.tune(t -> t.times(FAST, Duration.ofMillis(50), Duration.ofMillis(100)));
      // Modcron holds a code it never pasted anywhere and the app was never paired with it
      server.pairing("app", TwoServers.connecting(
          app.pairingCode(URI.create("ws://127.0.0.1:" + app.port() + "/modcron-bridge"))));
      server.start();
      await(() -> TwoServers.up(server, "app"), Duration.ofSeconds(20), "paired");
      // unpaired while Modcron is away: told while connected, Modcron would unpair too and stop dialling
      server.stopPairing("app");
      app.bridge().unpair();
      server.startPairing("app");
      await(() -> String.valueOf(server.statusText("app")).contains("is not paired with"),
          Duration.ofSeconds(20), "unknown key said as unknown: " + server.statusText("app"));
      assertThat(server.statusText("app")).doesNotContain("used");
    }
  }
}
