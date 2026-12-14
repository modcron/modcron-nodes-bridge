// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.bridge.side;

import java.time.Instant;
import java.util.Locale;
import java.util.UUID;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.node.JsonNodeFactory;
import tools.jackson.databind.node.ObjectNode;

/** What a Bridge In adds to a message that arrives: nothing, a {@code $bridge} key, or a wrapper. */
public enum ArrivalDetails {
  /** The payload arrives exactly as sent. */
  NONE,
  /** A payload that is a JSON object gets the key {@code $bridge}; any other arrives as sent. */
  IN_BRIDGE,
  /** The payload becomes the details, with what was sent under {@code payload}. */
  WRAPPED;

  /** The key {@link #IN_BRIDGE} adds, and Bridge Out and Bridge Call remove. */
  public static final String KEY = "$bridge";

  /** The saved value of {@link #IN_BRIDGE}. */
  public static final String IN_BRIDGE_OPTION = "in-bridge";

  /**
   * Reads a saved setting.
   *
   * @param value the setting; null, blank or unknown is none
   * @return what it means
   */
  public static ArrivalDetails of(String value) {
    if (value == null) {
      return NONE;
    }
    return switch (value.strip().toLowerCase(Locale.ROOT)) {
      case IN_BRIDGE_OPTION -> IN_BRIDGE;
      case "wrapped" -> WRAPPED;
      default -> NONE;
    };
  }

  /**
   * What arrives in this mode.
   *
   * @param payload what was sent (null or a null node for none)
   * @param name the name it was sent to
   * @param pairing the pairing's name
   * @param fromKind {@code app} or {@code server}
   * @param fromName the other side's name from its hello
   * @param call true for a call, false for a send
   * @param id the wire id
   * @param at the arrival time
   * @return the payload to hand on
   */
  public JsonNode apply(JsonNode payload, String name, String pairing, String fromKind,
      String fromName, boolean call, UUID id, Instant at) {
    if (this == NONE || (this == IN_BRIDGE && !(payload instanceof ObjectNode))) {
      return payload;
    }
    ObjectNode details = JsonNodeFactory.instance.objectNode();
    details.put("name", name);
    details.put("pairing", pairing);
    ObjectNode from = details.putObject("from");
    from.put("kind", fromKind);
    from.put("name", fromName);
    details.put("call", call);
    details.put("id", id.toString());
    details.put("at", at.toString());
    if (this == WRAPPED) {
      // the payload goes in as it is (also none or null): the wrapper is always an object
      details.set("payload", payload == null ? JsonNodeFactory.instance.nullNode() : payload);
      return details;
    }
    ObjectNode out = ((ObjectNode) payload).deepCopy();
    out.set(KEY, details);
    return out;
  }

  /**
   * Removes a top-level {@code $bridge} key from an object payload, so it never crosses back.
   *
   * @param payload what is to be sent
   * @return the payload without the key; the same one when there is nothing to remove or it is
   *     not an object
   */
  public static JsonNode strip(JsonNode payload) {
    if (payload instanceof ObjectNode object && object.has(KEY)) {
      ObjectNode copy = object.deepCopy();
      copy.remove(KEY);
      return copy;
    }
    return payload;
  }
}
