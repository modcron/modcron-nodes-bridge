// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.bridge;

import com.modcron.nodes.bridge.side.Side;

/**
 * The running instance of a Bridge pairing, its endpoint when it listens or its link when it
 * connects, as a node reaches it with {@code host.serviceInstance(pairing, PairingInstance.class)}.
 */
public interface PairingInstance {
  /**
   * {@return the pairing's running side}
   *
   * @throws com.modcron.node.MemberGone when it is not running yet or any more
   */
  Side side();
}
