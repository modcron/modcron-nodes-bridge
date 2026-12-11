// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.bridge;

import com.modcron.bridge.protocol.pairing.PairingCode;
import com.modcron.node.NodeError;
import com.modcron.node.NodeHost;
import com.modcron.nodes.bridge.side.Side;

/** The pairing's control actions, the same on every Bridge node: make a code, unpair. */
final class PairingActions {
  private PairingActions() {}

  /**
   * Makes a pairing code for the node's pairing and shows it in the node log.
   *
   * @param host the node's host, or null before it started
   * @param pairing the pairing's name
   */
  static void makeCode(NodeHost<?> host, String pairing) {
    if (host == null) {
      return;
    }
    try {
      Side side = Pairings.current().side(host, pairing);
      PairingCode code = side.makeCode();
      // TODO(landing blocker): a one-time secret does not belong in a log; return it to the caller
      // alone once a control action can answer (ActionAnswer), and log only that a code was made.
      host.log().info("Pairing code for '" + pairing + "', valid until " + code.expires()
          + " and usable once; paste it on the other side: " + code.text());
    } catch (NodeError e) {
      host.log().warn("No pairing code was made: " + e.getMessage());
      host.alarm("No pairing code was made: " + e.getMessage());
    }
  }

  /**
   * Ends the node's pairing: the keys and the connection go.
   *
   * @param host the node's host, or null before it started
   * @param pairing the pairing's name
   */
  static void unpair(NodeHost<?> host, String pairing) {
    if (host == null) {
      return;
    }
    try {
      Pairings.current().side(host, pairing).unpair();
      host.log().info("Unpaired '" + pairing + "': make a new pairing code to pair again.");
    } catch (NodeError e) {
      host.log().warn("Not unpaired: " + e.getMessage());
      host.alarm("Not unpaired: " + e.getMessage());
    }
  }
}
