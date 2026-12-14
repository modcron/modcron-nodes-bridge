// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.bridge;

import static org.assertj.core.api.Assertions.assertThat;

import com.modcron.node.DraftView;
import org.junit.jupiter.api.Test;

/** Checking a Bridge In's draft: what it says, and what it leaves alone. */
class BridgeInCheckTest {

  /** A draft with nothing connected anywhere, the reply connector included. */
  private static final DraftView NOTHING_CONNECTED = new DraftView() {
    @Override
    public boolean reachableDownstream(String nodeTypeId) {
      return false;
    }

    @Override
    public boolean reachableUpstream(String nodeTypeId) {
      return false;
    }

    @Override
    public boolean secretExists(String name) {
      return false;
    }

    @Override
    public boolean variableExists(String name) {
      return false;
    }

    @Override
    public boolean outputWired(String output) {
      return false;
    }
  };

  @Test
  void aBridgeInWithNothingOnItsReplyChecksClean() {
    // most Bridge Ins only take what a Bridge Out sends; a caller that waits is told in words
    BridgeIn.Config config = new BridgeIn.Config("to-alpha", "orders", null, null);
    assertThat(NOTHING_CONNECTED.replyConnected()).isFalse();
    assertThat(new BridgeIn().validate(config, NOTHING_CONNECTED)).isEmpty();
  }
}
