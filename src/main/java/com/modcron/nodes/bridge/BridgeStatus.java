// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.bridge;

import com.modcron.node.ActionAnswer;
import com.modcron.node.ActionLevel;
import com.modcron.node.ControlAction;
import com.modcron.node.NodeError;
import com.modcron.node.DraftView;
import com.modcron.node.Field;
import com.modcron.node.FieldKind;
import com.modcron.node.NodeType;
import com.modcron.node.Problem;
import com.modcron.node.Served;
import com.modcron.node.TriggerHost;
import com.modcron.node.TriggerNode;
import java.util.List;

/** Bridge Status: the other side came up or went away. */
@NodeType(
    id = "bridge-status",
    name = "Bridge Status",
    category = "bridge",
    icon = "plug-connected",
    description =
        "Sends the state of a Bridge pairing once at start, then on every change: {pairing,"
            + " state: \"up\", \"down\", \"starting\" or \"unpaired\", otherSide: {kind, name, id},"
            + " since, reason}. To go on only while the bridge is up, lead it to a Gate or a Control node.")
public class BridgeStatus
    implements TriggerNode<BridgeStatus.Config>, Served<BridgeStatus.Config> {

  /**
   * Bridge Status's configuration.
   *
   * @param pairing the pairing
   */
  public record Config(
      @Field(label = "Pairing", kind = FieldKind.SERVICE, serviceType = "bridge-pairing",
              required = true, help = "The Bridge pairing to watch.")
          String pairing) {}

  private volatile TriggerHost<Config> host;

  @Override
  public void start(TriggerHost<Config> host) {
    // the pairing sends its state through this node; it holds no listener
    this.host = host;
    NodeLines.watch(host, host.config().pairing());
  }

  @Override
  public void stop(TriggerHost<Config> host) {
    NodeLines.unwatch(host);
  }

  @Override
  public List<Problem> validate(Config config, DraftView draft) {
    return Problems.pairing(config.pairing());
  }

  /**
   * Makes a pairing code for this node's pairing, for the one who asked alone.
   *
   * @return the code, a secret answer: shown once, kept by no one
   * @throws NodeError if no code could be made, in words
   */
  @ControlAction(value = "make-pairing-code", label = "Make pairing code",
      level = ActionLevel.CONFIGURE,
      description = "Makes a pairing code, valid 10 minutes and usable once, shown only to you.")
  public ActionAnswer makePairingCode() throws NodeError {
    TriggerHost<Config> h = host;
    return PairingActions.makeCode(h, h == null ? null : h.config().pairing());
  }

  /**
   * Ends this node's pairing.
   *
   * @throws NodeError if it could not be ended (the keys stay), in words
   */
  @ControlAction(value = "unpair", label = "Unpair",
      level = ActionLevel.CREDENTIAL_UPKEEP,
      description = "Tells a connected other side, which unpairs too, then drops the pairing's keys"
          + " and its connection; pair again with a new code.")
  public void unpair() throws NodeError {
    TriggerHost<Config> h = host;
    PairingActions.unpair(h, h == null ? null : h.config().pairing());
  }
}
