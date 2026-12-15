// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.bridge;

import static com.modcron.nodes.bridge.TwoServers.await;
import static org.assertj.core.api.Assertions.assertThat;

import com.modcron.nodes.bridge.standin.StandInServer;
import java.nio.file.Path;
import java.time.Duration;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * An Unpair is said on both sides: "Unpaired here" on the side that unpaired, "'name' unpaired this
 * pairing" on the other, also where the engine queues what a node sends and sends a close at once,
 * and whatever knocks after it. Both servers have the same, default name, as two fresh
 * installations have.
 */
class UnpairToldTest {
  private static final String HERE = "Unpaired here: make a new pairing code to pair again";
  private static final String TOLD =
      "'modcron' unpaired this pairing: make a new pairing code to pair again";

  @TempDir Path dir;

  private static void pair(StandInServer hq, StandInServer branch) throws Exception {
    hq.pairing("tb", TwoServers.listening("branch", null));
    hq.start();
    hq.redeployPairing("tb", TwoServers.listening("branch", hq.address("branch")));
    branch.pairing("th", TwoServers.connecting(hq.side("tb").makeCode().text()));
    branch.start();
    // the lines, not only the connections: a side says it is up just after its connection opens
    await(() -> "Up: modcron".equals(hq.statusText("tb"))
        && "Up: modcron".equals(branch.statusText("th")), Duration.ofSeconds(20), "both up");
  }

  @Test
  void anUnpairOnTheListeningSideIsToldWhereTheEngineQueuesWhatIsSentAndClosesAtOnce()
      throws Exception {
    try (StandInServer hq = new StandInServer("modcron", dir.resolve("hq"));
        StandInServer branch = new StandInServer("modcron", dir.resolve("branch"))) {
      hq.queueSendsAsTheEngineDoes(Duration.ofMillis(20));
      pair(hq, branch);

      hq.side("tb").unpair();

      await(() -> TOLD.equals(branch.statusText("th")), Duration.ofSeconds(5),
          "the branch says who unpaired; it says '" + branch.statusText("th") + "'");
      assertThat(hq.statusText("tb")).isEqualTo(HERE);
      Thread.sleep(3000); // a side that was not told would knock again within this
      assertThat(hq.statusText("tb")).isEqualTo(HERE);
      assertThat(branch.statusText("th")).isEqualTo(TOLD);
      assertThat(branch.secretNames("th")).doesNotContain("other-key");
    }
  }

  @Test
  void aKnockRefusedAfterAnUnpairLeavesUnpairedHere() throws Exception {
    try (StandInServer hq = new StandInServer("modcron", dir.resolve("hq"));
        StandInServer branch = new StandInServer("modcron", dir.resolve("branch"))) {
      pair(hq, branch);
      // unpaired while the branch is away: it is not told, and knocks again with its old key
      branch.stopPairing("th");
      await(() -> !TwoServers.up(hq, "tb"), Duration.ofSeconds(10), "hq sees the branch gone");
      hq.side("tb").unpair();
      int knocks = hq.accepted();
      branch.startPairing("th");
      await(() -> hq.accepted() > knocks, Duration.ofSeconds(10), "the branch knocked again");
      Thread.sleep(1500);

      assertThat(hq.statusText("tb")).isEqualTo(HERE);
    }
  }

  @Test
  void anUnpairWhileAConnectionIsOpeningIsNotTurnedIntoUp() throws Exception {
    try (StandInServer hq = new StandInServer("modcron", dir.resolve("hq"));
        StandInServer branch = new StandInServer("modcron", dir.resolve("branch"))) {
      // hq unpairs while its side takes the new connection: after the connection is its own,
      // before it says it is up (it reads what its Bridge Ins take in between)
      java.util.concurrent.atomic.AtomicBoolean armed =
          new java.util.concurrent.atomic.AtomicBoolean(true);
      hq.onTakers(() -> {
        if (armed.get() && TwoServers.up(hq, "tb") && armed.compareAndSet(true, false)) {
          Thread unpairing = Thread.ofVirtual().start(() -> {
            try {
              hq.side("tb").unpair();
            } catch (Exception e) {
              throw new IllegalStateException(e);
            }
          });
          try {
            unpairing.join();
          } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
          }
        }
      });
      hq.pairing("tb", TwoServers.listening("branch", null));
      hq.start();
      hq.redeployPairing("tb", TwoServers.listening("branch", hq.address("branch")));
      branch.pairing("th", TwoServers.connecting(hq.side("tb").makeCode().text()));
      branch.start();
      await(() -> !armed.get(), Duration.ofSeconds(20), "hq unpaired while the connection opened");
      Thread.sleep(1500);

      assertThat(hq.statusText("tb")).isEqualTo(HERE);
    }
  }
}
