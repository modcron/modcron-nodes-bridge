// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.bridge;

import static com.modcron.nodes.bridge.TwoServers.await;
import static org.assertj.core.api.Assertions.assertThat;

import com.modcron.bridge.BridgeStatus;
import com.modcron.bridge.protocol.session.Timing;
import com.modcron.nodes.bridge.side.Side;
import com.modcron.nodes.bridge.side.Status;
import com.modcron.nodes.bridge.standin.StandInServer;
import com.modcron.nodes.bridge.standin.TestApp;
import java.net.URI;
import java.nio.file.Path;
import java.time.Duration;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * Unpairing is said before the keys go: Unpair tells a connected other side, which unpairs too; a
 * pairing told so by the other side drops its keys and says so; an unpaired connecting pairing
 * stops dialling until a new code is made.
 */
class UnpairedTest {
  static final Timing FAST = new Timing(Duration.ofMillis(200), Duration.ofMillis(800));
  /** Far longer than the backoff (50 ms, at most 100 ms): a pairing still dialling connects again. */
  static final Duration QUIET = Duration.ofSeconds(2);

  @TempDir Path dir;
  private TestApp app;
  private StandInServer server;

  @AfterEach
  void stop() {
    if (server != null) {
      server.close();
    }
    if (app != null) {
      app.close();
    }
  }

  private void pairWithAnApp() throws Exception {
    app = new TestApp(dir.resolve("app"), FAST);
    app.start();
    String code = app.pairingCode(URI.create("ws://127.0.0.1:" + app.port() + "/modcron-bridge"));
    startServer(code);
    await(() -> TwoServers.up(server, "app") && app.bridge().status().isUp(),
        Duration.ofSeconds(20), "paired and up");
  }

  private void startServer(String code) throws Exception {
    server = new StandInServer("modcron", dir.resolve("modcron"));
    server.tune(t -> t.times(FAST, Duration.ofMillis(50), Duration.ofMillis(100)));
    server.pairing("app", TwoServers.connecting(code));
    server.start();
  }

  /** No further connection within the quiet time: dialling has stopped. */
  private void assertNoMoreConnects() throws InterruptedException {
    int before = app.accepted();
    Thread.sleep(QUIET.toMillis());
    assertThat(app.accepted()).as("connections after the unpairing").isEqualTo(before);
  }

  @Test
  void unpairHereTellsTheAppWhichUnpairsTooAndStopsDialling() throws Exception {
    pairWithAnApp();
    Side side = TwoServers.side(server, "app");
    side.unpair();

    assertThat(side.isPaired()).isFalse();
    assertThat(side.status().state()).isEqualTo(Status.State.UNPAIRED);
    assertThat(side.statusText()).isEqualTo("Unpaired here: make a new pairing code to pair again");
    await(() -> app.bridge().status().state() == BridgeStatus.State.UNPAIRED, Duration.ofSeconds(10),
        "the app unpaired too");
    assertThat(app.bridge().status().reason())
        .isEqualTo("'modcron' unpaired this app: make a new pairing code to pair again");
    assertNoMoreConnects();
    assertThat(side.isUp()).isFalse();
  }

  @Test
  void anUnpairingSaidByTheOtherSideDropsTheKeysSaysSoAndStopsDiallingAcrossARestart()
      throws Exception {
    pairWithAnApp();
    app.bridge().unpair();

    Side side = TwoServers.side(server, "app");
    await(() -> side.status().state() == Status.State.UNPAIRED, Duration.ofSeconds(10),
        "unpaired here too");
    assertThat(side.isPaired()).isFalse();
    String words = "'test-app' unpaired this pairing: make a new pairing code to pair again";
    assertThat(side.status().state()).isEqualTo(Status.State.UNPAIRED);
    assertThat(side.status().reason()).isEqualTo(words);
    assertThat(side.statusText()).isEqualTo(words);
    // the status line is written after the state is set and sent to Bridge Status nodes
    await(() -> words.equals(server.statusText("app")), Duration.ofSeconds(5), "the status line");
    assertThat(server.secretNames("app")).doesNotContain("other-key");
    assertNoMoreConnects();

    // started again from its secrets, with the old code still in its settings: still unpaired,
    // still not dialling
    server.stopPairing("app");
    server.startPairing("app");
    Side again = TwoServers.side(server, "app");
    assertThat(again.status().state()).isEqualTo(Status.State.UNPAIRED);
    assertThat(again.statusText()).isEqualTo(words);
    assertNoMoreConnects();
  }

  @Test
  void aCodeMadeOnAnUnpairedConnectingPairingDialsAgainAndPairs() throws Exception {
    pairWithAnApp();
    Side side = TwoServers.side(server, "app");
    side.unpair();
    await(() -> app.bridge().status().state() == BridgeStatus.State.UNPAIRED, Duration.ofSeconds(10),
        "the app unpaired too");

    app.bridge().pairWith(side.makeCode().text());
    // isUp() holds once connected; the state turns UP right after
    await(() -> side.isUp() && side.status().state() == Status.State.UP
        && app.bridge().status().isUp(), Duration.ofSeconds(20),
        "paired again with the new code");
  }
}
