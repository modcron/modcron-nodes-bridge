// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.bridge;

import com.modcron.node.Hop;
import com.modcron.node.Incoming;
import com.modcron.node.Message;
import com.modcron.nodes.bridge.side.Status;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import tools.jackson.databind.node.JsonNodeFactory;
import tools.jackson.databind.node.ObjectNode;

/** What Bridge Status sends: the pairing's state, as a message whose origin is the pairing. */
final class StatusPayload {
  private StatusPayload() {}

  static ObjectNode payload(Status status) {
    ObjectNode payload = JsonNodeFactory.instance.objectNode();
    payload.put("pairing", status.pairing());
    payload.put("state", status.state().word());
    if (status.otherSide() != null) {
      payload.putObject("otherSide").put("kind", status.otherSide().kind())
          .put("name", status.otherSide().name()).put("id", status.otherSide().id());
    }
    payload.put("since", status.since().toString());
    if (status.reason() != null) {
      payload.put("reason", status.reason());
    }
    return payload;
  }

  /**
   * {@return the state as a new message, its one hop the pairing on this server}
   *
   * @param view the pairing's host
   * @param status the state
   */
  static Message message(EngineSideHost.View view, Status status) {
    ObjectNode payload = payload(status);
    Hop origin = new Hop("pairing:" + view.serviceName(), "Bridge pairing " + view.serviceName() + ": status",
        "bridge-pairing",
        "status", status.since(), payload, Set.of(), 5, Map.of(), null, view.serverId(),
        view.serverName());
    return view.newMessage(new Incoming(UUID.randomUUID().toString(), payload, Set.of(), 5,
        List.of(origin)));
  }
}
