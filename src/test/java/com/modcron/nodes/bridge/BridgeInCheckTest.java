// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.bridge;

import static org.assertj.core.api.Assertions.assertThat;

import com.modcron.node.DraftView;
import java.lang.reflect.InvocationHandler;
import java.lang.reflect.Proxy;
import java.util.List;
import org.junit.jupiter.api.Test;

/** Checking a Bridge In's draft: what it says, and what it leaves alone. */
class BridgeInCheckTest {

  /**
   * A draft with nothing connected anywhere, the reply connector included: every question is
   * answered no (or with an empty list), and what the draft answers by default stays its default.
   * Made as a proxy, so that no deprecated method of the draft is overridden here.
   */
  private static final DraftView NOTHING_CONNECTED = (DraftView) Proxy.newProxyInstance(
      DraftView.class.getClassLoader(), new Class<?>[] {DraftView.class}, (proxy, method, args) -> {
        if (method.isDefault()) {
          return InvocationHandler.invokeDefault(proxy, method, args);
        }
        if (method.getReturnType() == boolean.class) {
          return false;
        }
        if (method.getReturnType() == List.class) {
          return List.of();
        }
        throw new UnsupportedOperationException(method.getName());
      });

  @Test
  void aBridgeInWithNothingOnItsReplyChecksClean() {
    // most Bridge Ins only take what a Bridge Out sends; a caller that waits is told in words
    BridgeIn.Config config = new BridgeIn.Config("to-alpha", "orders", null, null, null);
    assertThat(NOTHING_CONNECTED.replyConnected()).isFalse();
    assertThat(new BridgeIn().validate(config, NOTHING_CONNECTED)).isEmpty();
  }
}
