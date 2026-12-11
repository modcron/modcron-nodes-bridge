// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.bridge.side;

import java.util.List;
import java.util.Map;
import tools.jackson.databind.JsonNode;

/** What became of an {@link Outgoing} message. */
public sealed interface Outcome {
  /** The other side took it (or had taken it before). */
  record Taken() implements Outcome {}

  /**
   * It left without being taken, or a call got no answer.
   *
   * @param words why, for the error output
   */
  record Failed(String words) implements Outcome {}

  /**
   * A call's answer.
   *
   * @param payload its payload
   * @param tags its tags
   * @param attachments its attachments
   */
  record Answered(JsonNode payload, Map<String, String> tags, List<Attached> attachments)
      implements Outcome {}
}
