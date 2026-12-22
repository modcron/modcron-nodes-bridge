// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.bridge.standin;

import com.modcron.node.Overloaded;

/**
 * What the Node API the tests run on says of a refusal of working memory. A server before Node API
 * 0.21 says "never" only in its words; from 0.21 on, a refusal says it by {@code never()}, and one
 * made with words alone says it never is not the case. A test that plays an older server means
 * something only on an older Node API.
 */
public final class OlderServer {
  private OlderServer() {}

  /** {@return whether the Node API's refusal has no {@code never()}, as on an older server} */
  public static boolean refusalSaysNeverOnlyInWords() {
    try {
      Overloaded.class.getMethod("never");
      return false;
    } catch (NoSuchMethodException e) {
      return true;
    }
  }
}
