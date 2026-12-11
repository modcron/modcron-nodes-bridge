// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.bridge.side;

import com.modcron.bridge.protocol.Frame;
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
 */
public record Arrival(UUID id, String to, JsonNode payload, Map<String, String> tags, int priority,
    String traceId, List<Frame.Hop> history, List<Attached> attachments) {
  /** Copies the collections. */
  public Arrival {
    tags = Map.copyOf(tags);
    history = List.copyOf(history);
    attachments = List.copyOf(attachments);
  }
}
