// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.bridge;

import com.modcron.node.Choice;
import com.modcron.node.FormView;
import com.modcron.node.NodeError;
import java.util.List;

/**
 * The drop-downs that list what the other side offers: the names it takes (Bridge Out's and Bridge
 * Call's To) and the names it sends (Bridge In's Name, for an app's events), from the running
 * pairing. While it does not run, the server shows the last list.
 */
final class PairingChoices {
  /** The source of the names the other side takes. */
  static final String TAKES = "takes";
  /** The source of the names the other side sends. */
  static final String SENDS = "sends";

  private PairingChoices() {}

  static List<Choice> of(FormView form, String pairing, String source) throws NodeError {
    if (pairing == null || pairing.isBlank()) {
      throw new NodeError("Choose the pairing first: its other side says what it offers.");
    }
    PairingInstance instance = form.serviceInstance(pairing, PairingInstance.class);
    return instance.side().choices(TAKES.equals(source) ? "to" : "name");
  }
}
