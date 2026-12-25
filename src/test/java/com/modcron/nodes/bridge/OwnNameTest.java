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
 * A server's own name is never kept as a secret: the engine blanks every secret value wherever it
 * appears, so a name kept there would vanish from the server's status lines, logs and events.
 */
class OwnNameTest {
  @TempDir Path dir;

  @Test
  void afterACodeWasMadeNoOwnSecretHoldsANameAndTheStatusNamesTheOtherSide() throws Exception {
    // two servers with the same, default name, as two fresh installations have
    try (StandInServer hq = new StandInServer("modcron", dir.resolve("hq"));
        StandInServer branch = new StandInServer("modcron", dir.resolve("branch"))) {
      hq.pairing("tb", TwoServers.listening("branch", null));
      hq.start();
      hq.redeployPairing("tb", TwoServers.listening("branch", hq.address("branch")));
      String code = hq.side("tb").makeCode().text();
      branch.pairing("to-hq", TwoServers.connecting(code));
      branch.start();
      await(() -> TwoServers.up(hq, "tb") && TwoServers.up(branch, "to-hq"),
          Duration.ofSeconds(20), "both up");

      assertThat(hq.secretValues()).doesNotContain("modcron");
      assertThat(branch.secretValues()).doesNotContain("modcron");
      await(() -> "Up: modcron".equals(hq.statusText("tb")), Duration.ofSeconds(5),
          "hq says 'Up: modcron', it says '" + hq.statusText("tb") + "'");
      // up is set before the line is written
      await(() -> "Up: modcron".equals(branch.statusText("to-hq")), Duration.ofSeconds(5),
          "the branch says 'Up: modcron', it says '" + branch.statusText("to-hq") + "'");
    }
  }

  @Test
  void aRenamedServerIsCalledByItsNewNameFromItsNextConnection() throws Exception {
    try (TwoServers s = new TwoServers(dir)) {
      s.pairAndStart();
      await(() -> "Up: alpha".equals(s.beta.statusText("to-alpha")), Duration.ofSeconds(5),
          "beta says 'Up: alpha'");
      // both renamed while their pairings run: no restart, the next connection says it
      s.alpha.rename("alpha-hq");
      s.beta.rename("beta-branch");
      s.beta.cutConnections();
      await(() -> "Up: alpha-hq".equals(s.beta.statusText("to-alpha"))
              && "Up: beta-branch".equals(s.alpha.statusText("to-beta")),
          Duration.ofSeconds(20), "beta says 'Up: alpha-hq' and alpha 'Up: beta-branch'");
    }
  }
}
