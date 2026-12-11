// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.bridge;

import com.modcron.node.HeldCaller;
import com.modcron.node.Message;
import com.modcron.nodes.bridge.side.Answering;
import com.modcron.nodes.bridge.side.Attached;
import java.util.ArrayList;
import java.util.List;

/** The caller a Bridge In holds for a call from the other side: its answer goes back across. */
final class AnsweringCaller implements HeldCaller {
  private final Answering answering;

  AnsweringCaller(Answering answering) {
    this.answering = answering;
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
    answering.error(why);
    return new Answered(0, -1);
  }
}
