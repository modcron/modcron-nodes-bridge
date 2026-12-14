// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.bridge;

import com.modcron.node.Choice;
import com.modcron.node.ActionAnswer;
import com.modcron.node.ActionLevel;
import com.modcron.node.ControlAction;
import com.modcron.node.DraftView;
import com.modcron.node.Field;
import com.modcron.node.FieldKind;
import com.modcron.node.FormView;
import com.modcron.node.NodeError;
import com.modcron.node.NodeType;
import com.modcron.node.Problem;
import com.modcron.node.Served;
import com.modcron.node.TriggerHost;
import com.modcron.node.TriggerNode;
import java.util.List;
import tools.jackson.databind.JsonNode;

/**
 * Bridge In: what the other side sends to a name arrives here. Its reply connector answers a
 * waiting Bridge Call on the other server, or an app's call.
 */
@NodeType(
    id = "bridge-in",
    name = "Bridge In",
    category = "triggers",
    icon = "arrow-bar-to-left",
    takesOutsideInput = true,
    replyConnector = true,
    description =
        "A message the other side of a Bridge pairing sends to this name arrives here, with its"
            + " trace, tags, priority, attachments and the hops it made over there. It is"
            + " acknowledged once it is in this flow, and never taken twice. A call (from Bridge"
            + " Call on the other server, or an app's call) is answered by what reaches the reply"
            + " connector. The name, description and example are what the other side's nodes"
            + " offer in their drop-downs.")
public class BridgeIn implements TriggerNode<BridgeIn.Config>, Served<BridgeIn.Config> {

  /**
   * Bridge In's configuration.
   *
   * @param pairing the pairing
   * @param name what the other side addresses
   * @param description shown to the other side
   * @param example an example payload, shown to the other side
   */
  public record Config(
      @Field(label = "Pairing", kind = FieldKind.SERVICE, serviceType = "bridge-pairing",
              required = true, help = "The Bridge pairing whose other side may send here.")
          String pairing,
      @Field(label = "Name", kind = FieldKind.SELECT, optionsFrom = PairingChoices.SENDS,
              optionsDependOn = {"pairing"}, required = true,
              help = "What the other side sends to: for an app, one of the events it sends, or"
                  + " a name of your own for the calls it makes.")
          String name,
      @Field(label = "Description", kind = FieldKind.MULTILINE,
              help = "What this does, shown to the other side.")
          String description,
      @Field(label = "Example payload", kind = FieldKind.JSON,
              help = "Optional: what a payload looks like, shown to the other side.")
          JsonNode example) {}

  private volatile TriggerHost<Config> host;

  @Override
  public void start(TriggerHost<Config> host) {
    // messages come from the pairing, which hands each to this node; it holds no listener
    this.host = host;
    NodeLines.watch(host, host.config().pairing());
  }

  @Override
  public void stop(TriggerHost<Config> host) {
    NodeLines.unwatch(host);
  }

  @Override
  public List<Choice> options(String source, Config config, FormView form) throws NodeError {
    return PairingChoices.of(form, config.pairing(), source);
  }

  @Override
  public List<Problem> validate(Config config, DraftView draft) {
    List<Problem> problems = Problems.pairing(config.pairing());
    String name = config.name() == null ? "" : config.name().strip();
    if (name.isEmpty()) {
      problems.add(Problem.error("name", "Give the name the other side sends to."));
    } else if (name.length() > 128) {
      problems.add(Problem.error("name", "A name is at most 128 characters."));
    } else {
      boolean taken = false;
      for (JsonNode other : draft.serviceMembers()) {
        taken |= name.equals(other.path("name").asString("").strip());
      }
      if (taken) {
        problems.add(Problem.error("name", "Another Bridge In takes '" + name
            + "' on this pairing: names are unique on a pairing."));
      }
    }
    if (!draft.replyConnected()) {
      problems.add(Problem.warning("name", "Nothing is connected to the reply connector: a"
          + " message sent to '" + name + "' is taken, but a call to it gets 'no answer:"
          + " nothing is connected to reply'."));
    }
    return problems;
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
      description = "Drops the pairing's keys and its connection; pair again with a new code.")
  public void unpair() throws NodeError {
    TriggerHost<Config> h = host;
    PairingActions.unpair(h, h == null ? null : h.config().pairing());
  }
}
