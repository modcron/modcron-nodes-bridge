// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.bridge;

import com.modcron.node.Message;
import com.modcron.node.NodeError;
import com.modcron.node.NodeHost;
import com.modcron.node.Outputs;
import com.modcron.node.WaitingMessage;
import com.modcron.nodes.bridge.side.Attached;
import com.modcron.nodes.bridge.side.Outcome;
import com.modcron.nodes.bridge.side.Outgoing;
import com.modcron.nodes.bridge.side.Side;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Set;
import java.util.UUID;

/**
 * What Bridge Out and Bridge Call do with a message: give it to the pairing and hand it back ("not
 * yet"), so it stays in the node's inbox, counted, visible and saved across a restart, until its
 * acknowledgement (or a call's answer) comes. The pairing then has the node's handed-back messages
 * offered again, and those whose outcome is known are taken from the inbox and sent on.
 */
final class Sender {
  /** What to do with a message to a side that is not connected. */
  enum WhenOffline {
    /** It stays in the inbox until the other side is back. */
    WAIT,
    /** It is dropped, and counted. */
    DROP,
    /** It leaves by the error output. */
    ERROR;

    static WhenOffline of(String value, WhenOffline otherwise) {
      if (value == null || value.isBlank()) {
        return otherwise;
      }
      return switch (value.strip().toLowerCase(Locale.ROOT)) {
        case "wait" -> WAIT;
        case "drop" -> DROP;
        case "error" -> ERROR;
        default -> otherwise;
      };
    }
  }

  /**
   * What the node was configured with.
   *
   * @param pairing the pairing's name
   * @param to the name on the other side
   * @param whenOffline what to do while the other side is offline
   * @param sendHistory whether the hops so far go with the message
   * @param timeLimit a call's time limit; null for Bridge Out
   */
  record Setup(String pairing, String to, WhenOffline whenOffline, boolean sendHistory,
      Duration timeLimit) {}

  private Sender() {}

  /**
   * Handles one message offered to the node: it may be new, or one handed back earlier.
   *
   * @param in the message
   * @param host the node's host
   * @param setup the node's configuration
   * @return what goes on: answers, errors, and the messages handed back again
   */
  static Outputs handle(Message in, NodeHost<?> host, Setup setup) {
    Side side;
    try {
      side = Pairings.current().side(host, setup.pairing());
    } catch (NodeError e) {
      // the pairing is not running (starting, restarting or failed): the message waits, and the
      // pairing has it offered again when it runs
      host.alarm(e.getMessage());
      return Outputs.notYet(in, null);
    }
    host.clearAlarm();
    Outputs result = Outputs.none();
    for (WaitingMessage waiting : host.inbox()) {
      if (!waiting.notYet() || waiting.id().equals(in.id())) {
        continue;
      }
      Outcome known = side.outcome(id(side, waiting.id()));
      if (known != null) {
        Message taken = host.take(waiting.id());
        if (taken != null) {
          result = add(result, taken, known);
        }
      }
    }
    UUID id = id(side, in.id());
    Outcome known = side.outcome(id);
    if (known != null) {
      return add(result, in, known);
    }
    if (!side.isUp() && !side.holds(id)) {
      switch (setup.whenOffline()) {
        case DROP -> {
          side.dropped();
          return result;
        }
        case ERROR -> {
          side.failedHere();
          return result.andError(in, side.otherName() + " is offline");
        }
        case WAIT -> {
          // given to the pairing below: it waits there, the message in the inbox
        }
      }
    }
    Outcome now = side.send(outgoing(in, host, side, id, setup));
    if (now != null) {
      if (now instanceof Outcome.Failed) {
        side.failedHere();
      }
      return add(result, in, now);
    }
    return result.andNotYet(in, null);
  }

  private static UUID id(Side side, String messageId) {
    return Carrying.wireId(side.serverId(), side.pairingName(), messageId);
  }

  private static Outgoing outgoing(Message in, NodeHost<?> host, Side side, UUID id,
      Setup setup) {
    Instant deadline = null;
    if (setup.timeLimit() != null) {
      Instant arrived = in.arrivedAt() != null ? in.arrivedAt() : host.now();
      deadline = arrived.plus(setup.timeLimit());
    }
    List<Attached> attachments = new ArrayList<>();
    in.attachments().values().forEach(a -> attachments.add(
        new Attached(a.name(), a.contentType(), a.asReadOnlyBuffer())));
    return new Outgoing(host.node().id(), id, setup.to(), deadline, setup.timeLimit(),
        in.payload(), Carrying.tagsOut(in.tags()), Carrying.priorityOut(in.priority()),
        in.traceId(), setup.sendHistory()
            ? Carrying.history(in, side.serverId(), side.serverName()) : List.of(),
        attachments);
  }

  private static Outputs add(Outputs result, Message message, Outcome outcome) {
    return switch (outcome) {
      case Outcome.Taken taken -> result;
      case Outcome.Failed failed -> result.andError(message, failed.words());
      case Outcome.Answered answered -> result.and("out", answer(message, answered));
    };
  }

  private static Message answer(Message request, Outcome.Answered answered) {
    Set<String> tags = new LinkedHashSet<>(request.tags());
    tags.addAll(Carrying.tagsIn(answered.tags()));
    Message out = request.withPayload(answered.payload()).withTags(tags);
    for (Attached a : answered.attachments()) {
      byte[] bytes = new byte[Math.toIntExact(a.size())];
      a.data().get(bytes);
      out = out.withAttachment(a.name(), a.contentType(), bytes);
    }
    return out;
  }
}
