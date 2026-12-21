// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.bridge;

import static com.modcron.nodes.bridge.TwoServers.await;
import static com.modcron.nodes.bridge.TwoServers.json;
import static org.assertj.core.api.Assertions.assertThat;

import com.modcron.nodes.bridge.standin.StandInNode;
import java.nio.file.Path;
import java.time.Duration;
import java.util.concurrent.atomic.AtomicBoolean;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * Messages to one name busy at the other side wait one busy wait, the lane's, doubled once a round:
 * the busy answer of a later message that follows an earlier one does not double it again,
 * and once the earlier one is taken the later ones go without its wait.
 */
class BusyLaneTest {
  @TempDir Path dir;

  @Test
  void twoMessagesToABusyNameWaitOneDoublingWaitNotTwo() throws Exception {
    try (TwoServers s = new TwoServers(dir)) {
      s.alpha.in("a-in", new BridgeIn.Config("to-beta", "orders", null, null, null), (m, r) -> {});
      StandInNode<?> out = s.beta.out("b-out", new BridgeOut.Config("to-alpha", "orders", null,
          null));
      s.pairAndStart();
      // busy for 3 s, each busy refusal taking 200 ms, so the second message waits after the
      // first at alpha and is refused (held) before it: one wait doubling a round sends again at
      // about 1.2 s and 3.4 s, so both are in by then; a wait doubled for each message sends again
      // at about 2.2 s and then 10.4 s
      AtomicBoolean busyNow = new AtomicBoolean(true);
      s.alpha.busy(name -> {
        boolean busy = busyNow.get();
        if (busy) {
          ReliabilityTest.sleep(200);
        }
        return busy;
      });
      long start = System.nanoTime();
      out.send(json("{\"n\": 0}"));
      out.send(json("{\"n\": 1}"));
      ReliabilityTest.sleep(3000);
      busyNow.set(false);
      await(() -> s.alpha.arrived().size() == 2, Duration.ofSeconds(30), "both taken");
      long tookMs = (System.nanoTime() - start) / 1_000_000;
      assertThat(tookMs).as("ms until both were taken").isLessThan(7000);
      assertThat(BridgeTest.numbers(s.alpha.arrived())).containsExactly(0, 1);
      assertThat(out.errors()).isEmpty();
    }
  }
}
