// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.bridge;

import static com.modcron.nodes.bridge.TwoServers.await;
import static org.assertj.core.api.Assertions.assertThat;

import com.modcron.bridge.protocol.session.Timing;
import com.modcron.node.ServiceRole;
import com.modcron.nodes.bridge.standin.StandInNode;
import com.modcron.nodes.bridge.standin.StandInServer;
import com.modcron.nodes.bridge.standin.TestApp;
import java.net.URI;
import java.nio.file.Path;
import java.time.Duration;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** A used or expired pairing code is refused in words, on the side that pasted it. */
class UsedCodeTest {
  static final Timing FAST = new Timing(Duration.ofMillis(200), Duration.ofMillis(800));

  static final String USED = "This pairing code was already used or has expired (a code is valid for 10 minutes, once): "
      + "make a new one on '%s' and paste it again.";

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
      String brief = "Pairing code already used or expired: make a new one on 'test-app' and paste it again";
      await(() -> String.valueOf(second.statusText("app")).equals(brief), Duration.ofSeconds(20),
          "the refusal in the pairing's line, not 'not paired': " + second.statusText("app"));
      // several retries later it is still one status and no alarm
      Thread.sleep(2_000);
      assertThat(second.statuses().stream()
          .filter(s -> s.message().payload().path("reason").asString("").equals(
              USED.formatted("test-app"))).count()).isEqualTo(1);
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
