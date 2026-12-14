// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.bridge.side;

import tools.jackson.databind.JsonNode;

/**
 * A Bridge In node of a pairing: a name this side takes.
 *
 * @param memberId the node
 * @param name what the other side addresses
 * @param description shown to the other side
 * @param example an example payload, or null
 * @param enabled false while the node is disabled: offered all the same, answered busy
 * @param details what the node adds to what arrives
 */
public record Taker(String memberId, String name, String description, JsonNode example,
    boolean enabled, ArrivalDetails details) {}
