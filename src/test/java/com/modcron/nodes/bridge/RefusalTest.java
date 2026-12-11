// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.bridge;

import static com.modcron.nodes.bridge.TwoServers.await;
import static org.assertj.core.api.Assertions.assertThat;

import com.modcron.bridge.standin.ConnectorWire;
import com.modcron.bridge.standin.StandInModcron;
import com.modcron.nodes.bridge.standin.StandInServer;
import java.net.URI;
import java.nio.file.Path;
import java.time.Duration;
import java.util.Random;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** A side that speaks another protocol version is refused, and the nodes say so in words. */
class RefusalTest {
  @TempDir Path dir;

  @Test
  void aNewerProtocolIsRefusedInWordsInTheNodeLineAndTheStatus() throws Exception {
    StandInServer alpha = new StandInServer("alpha", dir.resolve("alpha"));
    ScheduledExecutorService scheduler = Executors.newScheduledThreadPool(2);
    try (alpha) {
      alpha.pairing("to-newer", TwoServers.listening("newer", null));
      alpha.out("a-out", new BridgeOut.Config("to-newer", "orders", null, null));
      alpha.status("a-status", new com.modcron.nodes.bridge.BridgeStatus.Config("to-newer"));
      alpha.start();
      alpha.redeployPairing("to-newer", TwoServers.listening("newer", alpha.address("newer")));
      String code = alpha.side("to-newer").makeCode().text();

      try (StandInModcron newer = new StandInModcron(
          StandInModcron.Settings.of("newer", dir.resolve("newer")).protocol(2),
          new ConnectorWire(URI.create(alpha.address("newer")), scheduler, new Random(1),
              Duration.ofMillis(200)))) {
        newer.paste(code);
        newer.start();
        String words = "newer speaks bridge protocol 2; alpha speaks 1: update alpha";
        await(() -> String.valueOf(alpha.statusText("to-newer")).contains(words),
            Duration.ofSeconds(10), "the refusal in the pairing's line");
        await(() -> String.valueOf(alpha.nodeLine("a-out")).contains(words),
            Duration.ofSeconds(5), "the refusal in the node's line");
        assertThat(alpha.statuses().getLast().message().payload().get("reason").asString())
            .contains(words);
        assertThat(newer.closeReasons()).anyMatch(r -> r.contains(words));
      }
    } finally {
      scheduler.shutdownNow();
    }
  }
}
