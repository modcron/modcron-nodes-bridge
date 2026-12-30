// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.bridge;

import static com.modcron.nodes.bridge.TwoServers.await;
import static org.assertj.core.api.Assertions.assertThat;

import com.modcron.bridge.protocol.session.Timing;
import com.modcron.nodes.bridge.standin.CutProxy;
import java.nio.file.Path;
import java.time.Duration;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** A newer connection replaces one that one side still holds open. */
class ReplacedConnectionTest {
  @TempDir Path dir;

  @Test
  void bridgeStatusSaysDownBetweenTheTwoUps() throws Exception {
    try (TwoServers s = new TwoServers(dir)) {
      // the listening side does not time the old connection out, so the new one replaces it
      s.alpha.tune(t -> t.times(new Timing(Duration.ofSeconds(5), Duration.ofSeconds(120)),
          Duration.ofMillis(50), Duration.ofMillis(100)));
      s.beta.tune(t -> t.times(new Timing(Duration.ofMillis(200), Duration.ofMillis(800)),
          Duration.ofMillis(50), Duration.ofMillis(100)));
      s.alpha.status("a-status", new BridgeStatus.Config("to-beta"));
      s.pairAndStart(true);
      await(() -> upsAndDowns(s).contains("up"), Duration.ofSeconds(20), "up said");

      s.proxy.cut(CutProxy.Seen.CONNECTING_ONLY);
      await(() -> upsAndDowns(s).stream().filter(w -> w.equals("up")).count() == 2,
          Duration.ofSeconds(60), "up again: " + upsAndDowns(s));

      assertThat(s.alpha.logLines()).anyMatch(l -> l.contains("replaced the one before"));
      assertThat(upsAndDowns(s)).containsExactly("up", "down", "up");
      assertThat(s.alpha.statuses())
          .filteredOn(a -> BridgeTest.state(a.message()).equals("down"))
          .allMatch(a -> a.message().payload().path("reason").asString("")
              .equals("replaced by a newer connection"));
    }
  }

  private static List<String> upsAndDowns(TwoServers s) {
    return s.alpha.statuses().stream().map(a -> BridgeTest.state(a.message()))
        .filter(w -> w.equals("up") || w.equals("down")).toList();
  }
}
