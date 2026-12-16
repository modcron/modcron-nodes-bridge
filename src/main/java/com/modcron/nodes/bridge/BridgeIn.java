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
import com.modcron.node.HeldCaller;
import com.modcron.node.Message;
import com.modcron.node.NodeError;
import com.modcron.node.NodeType;
import com.modcron.node.Problem;
import com.modcron.node.Served;
import com.modcron.node.TriggerHost;
import com.modcron.node.TriggerNode;
import java.time.Duration;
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
            + " connector; with nothing connected there, the call is refused at once and the"
            + " caller is told so in words. The name, description and example are what the other side's nodes"
            + " offer in their drop-downs.")
public class BridgeIn implements TriggerNode<BridgeIn.Config>, Served<BridgeIn.Config> {

  /**
   * Bridge In's configuration.
   *
   * @param pairing the pairing
   * @param name what the other side addresses
   * @param description shown to the other side
   * @param example an example payload, shown to the other side
   * @param arrivalDetails what is added to what arrives: none, in $bridge or wrapped; a saved
   *     config without it means none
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
          JsonNode example,
      @Field(label = "Arrival details", kind = FieldKind.SELECT,
              options = {"none", "in-bridge", "wrapped"}, optionsFrom = ARRIVAL_DETAILS,
              defaultValue = "\"none\"",
              help = "Whether the message says where it came from. None: it arrives exactly as"
                  + " sent. In $bridge: a payload that is a JSON object gets the key $bridge with"
                  + " name, pairing, from (kind, name), call, id and at (a $bridge key already in the"
                  + " object is replaced); any other payload arrives as sent. The id is the Bridge"
                  + " message's id, call is true for a call."
                  + " Wrapped: the payload becomes name, pairing, from, call, id, at and"
                  + " payload, with what was sent under payload. Bridge Out and Bridge Call remove"
                  + " a $bridge key at the top of an object payload before sending, so it never"
                  + " goes back.")
          String arrivalDetails) {}

  /** The source of the Arrival details choices: saved values never change, their words may. */
  static final String ARRIVAL_DETAILS = "arrival-details";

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

  /**
   * A call from the other side: held until what reaches the reply connector answers it, or refused
   * at once when nothing in the deployed flow is connected there (read per call: a redeploy that
   * keeps this node running may change it).
   *
   * @throws NodeError nothing is connected to the reply connector, in words for the caller
   */
  @Override
  public void call(TriggerHost<Config> host, Message message, Duration deadline,
      HeldCaller caller) throws Exception {
    if (!host.replyConnected()) {
      throw new NodeError(noReplyConnected(host.config().name()));
    }
    Served.super.call(host, message, deadline, caller);
  }

  /** {@return the words a call is refused with when nothing is on the reply connector} */
  static String noReplyConnected(String name) {
    return "nothing is connected to the reply connector of '" + (name == null ? "" : name.strip())
        + "'; this call gets no answer";
  }

  @Override
  public List<Choice> options(String source, Config config, FormView form) throws NodeError {
    if (ARRIVAL_DETAILS.equals(source)) {
      return List.of(Choice.of("none", "None"), Choice.of("in-bridge", "In $bridge"),
          Choice.of("wrapped", "Wrapped"));
    }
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
      description = "Tells a connected other side, which unpairs too, then drops the pairing's keys"
          + " and its connection; pair again with a new code.")
  public void unpair() throws NodeError {
    TriggerHost<Config> h = host;
    PairingActions.unpair(h, h == null ? null : h.config().pairing());
  }
}
