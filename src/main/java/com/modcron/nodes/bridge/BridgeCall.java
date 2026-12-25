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
import com.modcron.node.Message;
import com.modcron.node.NodeHost;
import com.modcron.node.NodeError;
import com.modcron.node.NodeType;
import com.modcron.node.Outputs;
import com.modcron.node.ProcessNode;
import com.modcron.node.Problem;
import java.time.Duration;
import java.util.List;

/** Bridge Call: sends to a name the other side answers, and sends the answer out of 'out'. */
@NodeType(
    id = "bridge-call",
    name = "Bridge Call",
    category = "bridge",
    icon = "arrows-right-left",
    outputs = {"out"},
    oneWorker = true,
    description =
        "Sends the message to a name the other side of a Bridge pairing answers, and sends the"
            + " answer out of 'out' as the next step of this message. A call not acknowledged"
            + " within the time limit is withdrawn, never delivered late. Until its answer comes"
            + " the message stays in this node's inbox, counted and visible. While the other side"
            + " is offline it leaves by the error output (or waits, or is dropped, as chosen). So"
            + " HTTP In, Bridge Call and HTTP In's reply connector are one straight line, with the"
            + " work done on the other side.")
public class BridgeCall implements ProcessNode<BridgeCall.Config> {

  /**
   * Bridge Call's configuration.
   *
   * @param pairing the pairing
   * @param to the name on the other side
   * @param whenOffline wait, drop or error
   * @param sendHistory whether the hops so far go with the message
   * @param timeLimit how long to wait for the answer
   */
  public record Config(
      @Field(label = "Pairing", kind = FieldKind.SERVICE, serviceType = "bridge-pairing",
              required = true, help = "The Bridge pairing to send on.")
          String pairing,
      @Field(label = "To", kind = FieldKind.SELECT, optionsFrom = PairingChoices.TAKES,
              optionsDependOn = {"pairing"}, required = true,
              help = "The name on the other side, from what it offers (the last list it gave"
                  + " while it is offline).")
          String to,
      @Field(label = "When the other side is offline", kind = FieldKind.SELECT,
              options = {"wait", "drop", "error"}, defaultValue = "\"error\"",
              help = "Wait: the message stays in the inbox until the other side is back. Drop:"
                  + " it is dropped, and counted. Error: it leaves by the error output.")
          String whenOffline,
      @Field(label = "Send the history", kind = FieldKind.BOOLEAN, defaultValue = "true",
              help = "The places the message has been go with it, so the other side's history"
                  + " shows the whole way.")
          Boolean sendHistory,
      @Field(label = "Time limit", kind = FieldKind.DURATION, defaultValue = "\"30s\"",
              help = "How long to wait for the answer. A call not acknowledged by then is"
                  + " withdrawn, never delivered late; one taken but not answered leaves by the"
                  + " error output.")
          Duration timeLimit) {

    Sender.Setup setup() {
      return new Sender.Setup(pairing, to, Sender.WhenOffline.of(whenOffline,
          Sender.WhenOffline.ERROR), sendHistory == null || sendHistory,
          timeLimit == null || timeLimit.isZero() || timeLimit.isNegative()
              ? DEFAULT_TIME_LIMIT : timeLimit);
    }
  }

  static final Duration DEFAULT_TIME_LIMIT = Duration.ofSeconds(30);

  private volatile NodeHost<Config> host;
  private final java.util.concurrent.atomic.AtomicBoolean sweep =
      new java.util.concurrent.atomic.AtomicBoolean(true);

  @Override
  public void start(NodeHost<Config> host) {
    this.host = host;
    sweep.set(true); // a start: its inbox may hold messages the pairing has not been given
    NodeLines.watch(host, host.config().pairing());
  }

  @Override
  public void stop(NodeHost<Config> host) {
    NodeLines.unwatch(host);
  }

  @Override
  public Outputs onMessage(Message in, NodeHost<Config> host) throws Exception {
    return Sender.handle(in, host, host.config().setup(), sweep);
  }

  @Override
  public List<Choice> options(String source, Config config, FormView form) throws NodeError {
    return PairingChoices.of(form, config.pairing(), source);
  }

  @Override
  public List<Problem> validate(Config config, DraftView draft) {
    return Problems.call(config.pairing(), config.to(), config.whenOffline(), config.timeLimit());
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
    NodeHost<Config> h = host;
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
    NodeHost<Config> h = host;
    PairingActions.unpair(h, h == null ? null : h.config().pairing());
  }
}
