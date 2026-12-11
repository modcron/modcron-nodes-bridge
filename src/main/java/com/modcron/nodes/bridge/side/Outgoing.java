// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.bridge.side;

import com.modcron.bridge.protocol.Frame;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import tools.jackson.databind.JsonNode;

/**
 * A message a Bridge Out or Bridge Call node gives its pairing to send. It stays in the node's
 * inbox until its {@link Outcome} is known.
 *
 * @param memberId the node that sends it, nudged when its outcome is known
 * @param localId its message id in the node's inbox
 * @param id its message id on the wire, the same each time the node gives it
 * @param to the name on the other side
 * @param deadline for a call, when its time limit ends; null for a send
 * @param timeLimit for a call, its time limit, for the words; null for a send
 * @param payload its payload
 * @param tags its tags
 * @param priority its priority on the wire
 * @param traceId its trace id
 * @param history the hops so far, or none
 * @param attachments its attachments
 */
public record Outgoing(String memberId, String localId, UUID id, String to, Instant deadline, Duration timeLimit, JsonNode payload,
    Map<String, String> tags, int priority, String traceId, List<Frame.Hop> history,
    List<Attached> attachments) {
  /** Copies the collections. */
  public Outgoing {
    tags = Map.copyOf(tags);
    history = List.copyOf(history);
    attachments = List.copyOf(attachments);
  }

  /** {@return whether an answer is awaited} */
  public boolean isCall() {
    return deadline != null;
  }

  /** {@return the bytes it counts in the window: payload text and attachments} */
  long bytes() {
    long sum = payload.toString().length();
    for (Attached a : attachments) {
      sum += a.size();
    }
    return sum;
  }
}
