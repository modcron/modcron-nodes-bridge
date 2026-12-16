// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.bridge.side;

/**
 * A Bridge Status node did not take a state now (the server is busy, the node is switched off or
 * was just redeployed): the side offers its latest state again each second.
 */
public final class StatusRefused extends Exception {
  private static final long serialVersionUID = 1L;

  /** The node's name, for the log. */
  private final String node;

  /**
   * Makes one.
   *
   * @param node the node's name
   * @param words why, in the engine's words
   */
  public StatusRefused(String node, String words) {
    super(words, null, false, false);
    this.node = node;
  }

  /** {@return the node's name} */
  public String node() {
    return node;
  }
}
