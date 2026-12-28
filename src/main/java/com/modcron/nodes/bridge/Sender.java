// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.bridge;

import com.modcron.node.MemoryLease;
import com.modcron.node.Message;
import com.modcron.node.NodeError;
import com.modcron.node.NodeHost;
import com.modcron.node.Outputs;
import com.modcron.node.Overloaded;
import com.modcron.node.WaitingMessage;
import com.modcron.nodes.bridge.side.ArrivalDetails;
import com.modcron.nodes.bridge.side.Attached;
import com.modcron.nodes.bridge.side.Outcome;
import com.modcron.nodes.bridge.side.Outgoing;
import com.modcron.nodes.bridge.side.Side;
import com.modcron.nodes.bridge.side.Sizes;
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
   * @param sweep set when the node may hold handed-back messages the pairing has not been given
   *     (the node started, or a message was handed back while the pairing was not running)
   * @return what goes on: answers, errors, and the messages handed back again
   */
  static Outputs handle(Message in, NodeHost<?> host, Setup setup,
      java.util.concurrent.atomic.AtomicBoolean sweep) {
    Side side;
    try {
      side = Pairings.current().side(host, setup.pairing());
    } catch (NodeError e) {
      // the pairing is not running (starting, restarting or failed): the message waits, and the
      // pairing has it offered again when it runs
      sweep.set(true);
      host.alarm(e.getMessage());
      return Outputs.notYet(in, null);
    }
    host.clearAlarm();
    Outputs result = Outputs.none();
    UUID id = id(side, in.id());
    Outcome mine = null;
    for (Side.Done done : side.finishedFor(host.node().id())) {
      if (done.id().equals(id)) {
        mine = done.outcome();
        continue;
      }
      Message taken = host.take(done.localId());
      if (taken != null) {
        result = add(result, taken, done.outcome(), host);
      }
    }
    if (mine != null) {
      result = add(result, in, mine, host);
    } else {
      result = give(result, in, host, side, id, setup);
    }
    if (sweep.getAndSet(false)) {
      // A nudge offers only the oldest handed-back message: those handed back while the pairing
      // was not running (at a start, a restart of the node or of the pairing) are given to it
      // here, in inbox order, and stay in the inbox until their outcome is known.
      for (WaitingMessage waiting : host.inbox()) {
        if (!waiting.notYet() || waiting.id().equals(in.id())
            || side.holds(id(side, waiting.id()))) {
          continue;
        }
        Message other = host.take(waiting.id());
        if (other != null) {
          try {
            result = give(result, other, host, side, id(side, other.id()), setup);
          } catch (RuntimeException e) {
            // taken, so never dropped by a failure here: back as not yet, and swept again
            sweep.set(true);
            host.log().warn("Message " + other.id() + " could not be given to the pairing now: "
                + e.getMessage());
            result = result.andNotYet(other, null);
          }
        }
      }
    }
    return result;
  }

  /** Gives one message the pairing does not hold yet to it, as the offline choice says. */
  private static Outputs give(Outputs result, Message in, NodeHost<?> host, Side side, UUID id,
      Setup setup) {
    if (!side.isUp() && !side.holds(id)) {
      switch (setup.whenOffline()) {
        case DROP -> {
          side.dropped();
          return result;
        }
        case ERROR -> {
          side.failedHere();
          String other = side.knownOtherName();
          return result.andError(in, "Bridge pairing '" + side.pairingName() + "': the other side"
              + (other == null ? "" : " (" + other + ")") + " is offline");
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
      return add(result, in, now, host);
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
    return new Outgoing(host.node().id(), in.id(), id, setup.to(), deadline, setup.timeLimit(),
        ArrivalDetails.strip(in.payload()), Carrying.tagsOut(in.tags()), in.priority(),
        in.traceId(), setup.sendHistory()
            ? Carrying.history(in, side.serverId(), side.serverName()) : List.of(),
        attachments);
  }

  private static Outputs add(Outputs result, Message message, Outcome outcome,
      NodeHost<?> host) {
    return switch (outcome) {
      case Outcome.Taken taken -> result;
      case Outcome.Failed failed -> result.andError(message, failed.words());
      case Outcome.Answered answered -> {
        try {
          yield result.and("out", answer(message, answered, host));
        } catch (Overloaded e) {
          yield result.andError(message, "answered, but this server has no room in its working"
              + " memory for the answer's attachments (" + Sizes.mb(bytes(answered)) + ") now: "
              + e.getMessage());
        }
      }
    };
  }

  /**
   * The answer as a message: its attachments are counted in this node's working memory and put on
   * it as they were received, not copied.
   */
  private static Message answer(Message request, Outcome.Answered answered, NodeHost<?> host) {
    Set<String> tags = new LinkedHashSet<>(request.tags());
    tags.addAll(Carrying.tagsIn(answered.tags()));
    Message out = request.withPayload(answered.payload()).withTags(tags);
    if (answered.attachments().isEmpty()) {
      return out;
    }
    Attachments.Names names = Attachments.names(
        answered.attachments().stream().map(Attached::name).toList(),
        request.attachments().keySet());
    try (MemoryLease lease = host.memory().reserve(bytes(answered))) {
      for (int i = 0; i < names.each().size(); i++) {
        Attached a = answered.attachments().get(i);
        byte[] received = a.receivedArray();
        if (received == null) {
          received = new byte[Math.toIntExact(a.size())];
          a.data().get(received);
        }
        out = Attachments.attach(out, lease, names.each().get(i), a.contentType(), received);
      }
    }
    if (names.changed() != null) {
      host.log().info("The answer to message " + request.id() + " " + names.changed());
    }
    return out;
  }

  private static long bytes(Outcome.Answered answered) {
    return answered.attachments().stream().mapToLong(Attached::size).sum();
  }
}
