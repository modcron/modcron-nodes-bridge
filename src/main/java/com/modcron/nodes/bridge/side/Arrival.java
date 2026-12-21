// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.bridge.side;

import com.modcron.bridge.protocol.Frame;
import com.modcron.node.MemoryLease;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import tools.jackson.databind.JsonNode;

/**
 * A message the other side sent, whole (its attachments arrived and checked), for a Bridge In.
 *
 * @param id its message id
 * @param to the name it is for
 * @param payload its payload
 * @param tags its tags
 * @param priority its priority on the wire
 * @param traceId its trace id
 * @param history where it has been, the other side's hop last
 * @param attachments its attachments
 * @param lease the working memory its attachments are held in, reserved as they arrived: the host
 *     hands them on from it without a copy ({@link MemoryLease#attachment}); null when it has none
 * @param counted the working memory its JSON was counted to need before it was read, in bytes; 0
 *     when it was read uncounted (one transport message or less)
 */
public record Arrival(UUID id, String to, JsonNode payload, Map<String, String> tags, int priority,
    String traceId, List<Frame.Hop> history, List<Attached> attachments, MemoryLease lease,
    long counted) {
  /** Copies the collections. */
  public Arrival {
    tags = Map.copyOf(tags);
    history = List.copyOf(history);
    attachments = List.copyOf(attachments);
  }
}
