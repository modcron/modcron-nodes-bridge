// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.bridge.standin;

import com.modcron.node.Overloaded;

/**
 * A refusal of working memory as a server on Node API 0.21 or later throws it: it says {@code
 * never()} itself, whatever its words. The plugin is built on an older Node API, so this is how a
 * test meets the method.
 */
public final class SayingNever extends Overloaded {
  private static final long serialVersionUID = 1L;
  private final boolean never;

  /**
   * A refusal.
   *
   * @param words what it says
   * @param never what {@link #never()} says
   */
  public SayingNever(String words, boolean never) {
    super(words, words, "");
    this.never = never;
  }

  /** {@return whether the server can never give it} */
  @SuppressWarnings("MissingOverride") // overrides it on Node API 0.21 and later only
  public boolean never() {
    return never;
  }
}
