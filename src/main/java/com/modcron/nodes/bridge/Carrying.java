// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.bridge;

import com.modcron.bridge.protocol.Frame;
import com.modcron.node.Hop;
import com.modcron.node.Message;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;

/** How a Modcron message's parts cross the bridge and back. */
final class Carrying {
  private Carrying() {}

  /**
   * {@return a message's id on the wire: the same each time its node gives it}
   *
   * @param serverId this server's id
   * @param pairing the pairing's name
   * @param messageId the message's id in the node's inbox
   */
  static UUID wireId(String serverId, String pairing, String messageId) {
    return UUID.nameUUIDFromBytes((serverId + "\n" + pairing + "\n" + messageId)
        .getBytes(StandardCharsets.UTF_8));
  }

  /**
   * {@return tags as the wire carries them: each tag a key with an empty value}
   *
   * @param tags Modcron's tags
   */
  static Map<String, String> tagsOut(Set<String> tags) {
    Map<String, String> map = new LinkedHashMap<>();
    for (String tag : tags) {
      map.put(tag, "");
    }
    return map;
  }

  /**
   * {@return tags as Modcron keeps them: a key alone, or key=value}
   *
   * @param tags the wire's tags
   */
  static Set<String> tagsIn(Map<String, String> tags) {
    Set<String> set = new LinkedHashSet<>();
    tags.forEach((k, v) -> set.add(v == null || v.isEmpty() ? k : k + "=" + v));
    return set;
  }

  /**
   * {@return a priority on the wire: higher is more urgent, Modcron's default 5 is 0}
   *
   * @param priority Modcron's, 0 (most urgent) to 9
   */
  static int priorityOut(int priority) {
    return 5 - priority;
  }

  /**
   * {@return a priority in Modcron: 0 (most urgent) to 9}
   *
   * @param priority the wire's
   */
  static int priorityIn(int priority) {
    return Math.clamp(5L - priority, 0, 9);
  }

  /**
   * {@return a message's history as hops on the wire}
   *
   * @param message the message
   * @param serverId this server's id, for hops made here
   * @param serverName this server's name
   */
  static List<Frame.Hop> history(Message message, String serverId, String serverName) {
    List<Frame.Hop> hops = new ArrayList<>();
    for (Hop hop : message.history()) {
      // Node API 0.10: a hop carries the server it was made on (hop.serverId(), serverName())
      hops.add(new Frame.Hop(serverId, serverName, Frame.Kind.SERVER, hop.nodeName(), hop.at()));
    }
    return hops;
  }
}
