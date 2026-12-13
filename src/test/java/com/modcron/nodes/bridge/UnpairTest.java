// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.bridge;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.modcron.node.NodeError;
import com.modcron.nodes.bridge.standin.StandInNode;
import java.lang.reflect.Method;
import java.nio.file.Path;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** Unpair refused: whoever pressed it is told why, in words, and the pairing stays as it was. */
class UnpairTest {
  @TempDir Path dir;

  @Test
  void anUnpairTheServerRefusesAnswersWithTheRefusalAndKeepsTheKeys() throws Exception {
    try (TwoServers s = new TwoServers(dir)) {
      StandInNode<?> out = s.beta.out("b-out", new BridgeOut.Config("to-alpha", "orders", null,
          null));
      s.pairAndStart();
      List<String> kept = s.beta.secretNames("to-alpha");
      assertThat(kept).contains("own-key", "other-key");

      // the engine's words for a key that may only operate
      s.beta.refuseSecretWrites("This action changes a credential: it needs a configure key;"
          + " yours is an operate key.");
      BridgeOut node = (BridgeOut) out.instance();
      assertThatThrownBy(node::unpair).isInstanceOf(NodeError.class)
          .hasMessage("Not unpaired: This action changes a credential: it needs a configure key;"
              + " yours is an operate key.");

      // the caller has the answer: not an alarm as well
      assertThat(out.alarm()).isNull();
      assertThat(s.beta.secretNames("to-alpha")).isEqualTo(kept);
      assertThat(s.beta.side("to-alpha").isPaired()).isTrue();
      assertThat(s.beta.side("to-alpha").isUp()).isTrue();
    }
  }

  @Test
  void everyBridgeNodesUnpairCanAnswerWithARefusal() throws Exception {
    for (Class<?> type : List.of(BridgeIn.class, BridgeOut.class, BridgeCall.class,
        BridgeStatus.class)) {
      Method unpair = type.getMethod("unpair");
      assertThat(unpair.getExceptionTypes()).as(type.getSimpleName()).contains(NodeError.class);
    }
  }
}
