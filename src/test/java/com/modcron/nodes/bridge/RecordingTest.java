// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.bridge;

import static com.modcron.nodes.bridge.TwoServers.await;
import static com.modcron.nodes.bridge.TwoServers.json;
import static org.assertj.core.api.Assertions.assertThat;

import com.modcron.nodes.bridge.standin.StandInNode;
import java.io.IOException;
import java.nio.file.Path;
import java.time.Duration;
import java.util.concurrent.atomic.AtomicBoolean;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * A side that cannot record the ids it takes (a full disk) takes nothing: never taken twice, and
 * said in words; once it can again, every message arrives exactly once.
 */
class RecordingTest {
  @TempDir Path dir;

  @Test
  void aFullDiskTakesNothingSaysSoAndLosesNothingOnceItHasRoom() throws Exception {
    AtomicBoolean full = new AtomicBoolean();
    try (TwoServers s = new TwoServers(dir)) {
      s.alpha.tune(t -> t.disk(file -> {
        if (full.get() && file.equals("taken.ids")) {
          throw new IOException("No space left on device");
        }
      }));
      s.alpha.in("a-in", new BridgeIn.Config("to-beta", "orders", null, null), (m, r) -> {});
      StandInNode<?> out = s.beta.out("b-out", new BridgeOut.Config("to-alpha", "orders", null,
          null));
      s.pairAndStart();
      for (int i = 0; i < 10; i++) {
        out.send(json("{\"n\": " + i + "}"));
      }
      await(() -> s.alpha.arrived().size() == 10, Duration.ofSeconds(10), "the first ten");

      full.set(true);
      for (int i = 10; i < 30; i++) {
        out.send(json("{\"n\": " + i + "}"));
      }
      await(() -> s.alpha.logLines().stream().anyMatch(l -> l.contains(
          "cannot record the messages it takes")), Duration.ofSeconds(10), "the words");
      ReliabilityTest.sleep(1500);
      assertThat(s.alpha.arrived()).as("nothing taken while it cannot be recorded").hasSize(10);
      assertThat(out.inboxSize()).as("the sender keeps them").isEqualTo(20);

      full.set(false);
      await(() -> s.alpha.arrived().size() >= 30, Duration.ofSeconds(20), "the other twenty");
      ReliabilityTest.sleep(1000); // a repeat would show here
      assertThat(BridgeTest.numbers(s.alpha.arrived())).isEqualTo(BridgeTest.range(30));
      await(() -> out.inboxSize() == 0, Duration.ofSeconds(10), "the sender's inbox empty");
    }
  }
}
