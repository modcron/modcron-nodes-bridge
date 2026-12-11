// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.bridge.side;

import java.util.List;
import java.util.Map;
import tools.jackson.databind.JsonNode;

/** Where a Bridge In's answer to a call goes: back to the caller on the other side. Once. */
public interface Answering {
  /**
   * The answer.
   *
   * @param payload its payload
   * @param tags its tags
   * @param attachments its attachments
   */
  void answer(JsonNode payload, Map<String, String> tags, List<Attached> attachments);

  /**
   * No answer: the call failed, or its time ran out.
   *
   * @param words why
   */
  void error(String words);
}
