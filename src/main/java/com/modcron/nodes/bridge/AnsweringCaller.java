// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.bridge;

import com.modcron.node.HeldCaller;
import com.modcron.node.Message;
import com.modcron.nodes.bridge.side.Answering;
import com.modcron.nodes.bridge.side.Attached;
import java.util.ArrayList;
import java.util.List;
import java.util.function.Consumer;

/** The caller a Bridge In holds for a call from the other side: its answer goes back across. */
final class AnsweringCaller implements HeldCaller {
  /** What the other side is told when this server ends the call before it is answered. */
  static final String GONE = "The call ended on the other server before it was answered: it may"
      + " have been carried out, so check before sending it again";

  private final Answering answering;
  private final Consumer<String> log;

  /**
   * A caller for one call.
   *
   * @param answering where its answer goes
   * @param log this server's log, for the engine's words when it ends the call unanswered
   */
  AnsweringCaller(Answering answering, Consumer<String> log) {
    this.answering = answering;
    this.log = log;
  }

  @Override
  public Answered answer(Message reply) {
    if (reply.error() != null) {
      answering.error(reply.error().what());
      return new Answered(0, -1);
    }
    List<Attached> attachments = new ArrayList<>();
    reply.attachments().values().forEach(a -> attachments.add(
        new Attached(a.name(), a.contentType(), a.asReadOnlyBuffer())));
    answering.answer(reply.payload(), Carrying.tagsOut(reply.tags()), attachments);
    long bytes = attachments.stream().mapToLong(Attached::size).sum();
    return new Answered(0, bytes);
  }

  @Override
  public Answered timedOut() {
    answering.error("no answer within the caller's time (is Bridge In's reply connected?)");
    return new Answered(0, -1);
  }

  @Override
  public Answered gone(String why) {
    // the other side is told this plugin's own words, never the engine's; those go to the log
    log.accept(why);
    answering.error(GONE);
    return new Answered(0, -1);
  }
}
