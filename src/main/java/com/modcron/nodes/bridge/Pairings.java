// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.bridge;

import com.modcron.node.MemberGone;
import com.modcron.node.NodeError;
import com.modcron.node.NodeHost;
import com.modcron.nodes.bridge.side.Side;

/**
 * How a Bridge node reaches the running side of the pairing it names: {@code
 * host.serviceInstance(...)}, the running link or endpoint of the node's service. Tests may put a
 * stand-in engine's in its place with {@link #use}.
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
      try {
        return host.serviceInstance(pairing, PairingInstance.class).side();
      } catch (MemberGone e) {
        throw new NodeError(e.getMessage());
      }
    };

    private Holder() {}
  }
}
