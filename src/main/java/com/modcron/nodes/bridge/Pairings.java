// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.bridge;

import com.modcron.node.NodeError;
import com.modcron.node.NodeHost;
import com.modcron.nodes.bridge.side.Side;

/**
 * How a Bridge node reaches the running side of the pairing it names. On Node API 0.10 this is
 * {@code host.service(...)}, the running link or endpoint of the node's service; until that lands
 * on the engine, tests put a stand-in engine's in its place with {@link #use}.
 */
@FunctionalInterface
public interface Pairings {
  /**
   * {@return the running side of a pairing}
   *
   * @param host the node's host
   * @param pairing the pairing's name, as the node names it
   * @throws NodeError when it does not run, in words
   */
  Side side(NodeHost<?> host, String pairing) throws NodeError;

  /** {@return how nodes reach their pairings now} */
  static Pairings current() {
    return Holder.current;
  }

  /**
   * Puts another way to reach pairings in place (a stand-in engine's, in tests).
   *
   * @param pairings the new way
   */
  static void use(Pairings pairings) {
    Holder.current = pairings;
  }

  /** Where the current way is kept. */
  final class Holder {
    private static volatile Pairings current = (host, pairing) -> {
      throw new NodeError("The pairing '" + pairing + "' cannot be reached: this server does not"
          + " run Bridge pairings yet (they need Node API 0.10).");
    };

    private Holder() {}
  }
}
