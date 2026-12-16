// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.bridge;

import static com.modcron.nodes.bridge.TwoServers.await;
import static org.assertj.core.api.Assertions.assertThat;

import java.nio.file.Path;
import java.time.Duration;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * A listening pairing stopped (a redeploy) while a connection is half way through its handshake:
 * the other side, already up on it, goes down and connects again to the pairing that runs now,
 * never staying up on the stopped one.
 *
 * <p>Beta's {@code hello} is held back on alpha, so beta is up while alpha's session still waits
 * for it; alpha's pairing is redeployed in that moment and the hello handed on after.
 */
class StoppedWhileConnectingTest {
  private static final Duration WITHIN = Duration.ofSeconds(10);
  /** Beta's handshake messages are frames 1 and 2; its {@code hello} is frame 3. */
  private static final int BETAS_HELLO = 3;

  @TempDir Path dir;

  private static void stopHalfWay(TwoServers s) throws Exception {
    s.alpha.holdFramesFrom(BETAS_HELLO);
    s.beta.cutConnections();
    await(() -> s.alpha.heldFrames() > 0 && TwoServers.up(s.beta, "to-alpha"), WITHIN,
        "beta up again, its hello held on alpha; beta: " + s.beta.statusText("to-alpha"));
    assertThat(TwoServers.up(s.alpha, "to-beta")).isFalse();
    s.alpha.redeployPairing("to-beta",
        TwoServers.listening("beta", s.alpha.address("beta")));
    s.alpha.releaseHeldFrames();
  }

  private static void goesDownThenUpOnTheNewPairing(TwoServers s) {
    await(() -> !TwoServers.up(s.beta, "to-alpha"), WITHIN,
        "beta down: the connection it was up on belongs to a stopped pairing; beta: "
            + s.beta.statusText("to-alpha"));
    await(() -> TwoServers.up(s.alpha, "to-beta") && TwoServers.up(s.beta, "to-alpha"),
        Duration.ofSeconds(20), "both up again on the pairing that runs now");
  }

  @Test
  void theStoppedPairingsConnectionsAreClosedAsTheEngineDoes() throws Exception {
    try (TwoServers s = new TwoServers(dir)) {
      s.pairAndStart();
      stopHalfWay(s);
      goesDownThenUpOnTheNewPairing(s);
    }
  }

  @Test
  void aConnectionThatOpensOnAStoppedPairingIsClosedByThePairingItself() throws Exception {
    try (TwoServers s = new TwoServers(dir)) {
      s.pairAndStart();
      // the pairing alone, without the engine closing the stopped pairing's connections
      s.alpha.leaveConnectionsOpenWhenStopped(true);
      stopHalfWay(s);
      goesDownThenUpOnTheNewPairing(s);
    }
  }
}
