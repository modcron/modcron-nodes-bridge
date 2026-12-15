// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.bridge;

import com.modcron.bridge.protocol.pairing.PairingCode;
import com.modcron.node.ActionAnswer;
import com.modcron.node.NodeError;
import com.modcron.node.NodeHost;
import com.modcron.nodes.bridge.side.Side;

/** The pairing's control actions, the same on every Bridge node: make a code, unpair. */
final class PairingActions {
  private PairingActions() {}

  /**
   * Makes a pairing code for the node's pairing. The code goes back to the one who asked alone;
   * the node log says only that one was made, and this side keeps only a hash of it.
   *
   * @param host the node's host, or null before it started
   * @param pairing the pairing's name
   * @return the code, as a secret answer
   * @throws NodeError if no code could be made, in words
   */
  static ActionAnswer makeCode(NodeHost<?> host, String pairing) throws NodeError {
    if (host == null) {
      throw new NodeError("The node has not started yet: deploy it, then make the code.");
    }
    Side side = Pairings.current().side(host, pairing);
    PairingCode code = side.makeCode();
    host.log().info("A pairing code for '" + pairing + "' was made, valid until "
        + code.expires() + " and usable once.");
    return ActionAnswer.secret(code.text());
  }

  /**
   * Ends the node's pairing: the keys and the connection go. A refusal (the key that asked may not
   * configure, the secrets cannot be written) is the action's answer, in words; the keys stay.
   *
   * @param host the node's host, or null before it started
   * @param pairing the pairing's name
   * @throws NodeError if the pairing could not be ended, in words
   */
  static void unpair(NodeHost<?> host, String pairing) throws NodeError {
    if (host == null) {
      return;
    }
    try {
      Pairings.current().side(host, pairing).unpair();
    } catch (com.modcron.nodes.bridge.side.Side.UnpairNotFinished e) {
      // unpaired here, not finished: its own words, not "Not unpaired"
      host.log().warn(e.getMessage());
      throw e;
    } catch (NodeError e) {
      host.log().warn("Not unpaired: " + e.getMessage());
      throw new NodeError("Not unpaired: " + e.getMessage(), e);
    }
    host.log().info("Unpaired '" + pairing + "': make a new pairing code to pair again.");
  }
}
