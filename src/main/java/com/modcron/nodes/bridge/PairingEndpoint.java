// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.bridge;

import com.modcron.node.EndpointHost;
import com.modcron.node.HttpReply;
import com.modcron.node.HttpRequest;
import com.modcron.node.MemberGone;
import com.modcron.node.PendingReply;
import com.modcron.node.ServiceEndpoint;
import com.modcron.node.ServiceState;
import com.modcron.node.WebSocketAnswer;
import com.modcron.nodes.bridge.side.Side;
import java.time.Clock;

/**
 * The listening side of a Bridge pairing: WebSockets at {@code /bridge<path>} on the flows port,
 * each one a session of the pairing's side.
 */
public final class PairingEndpoint implements ServiceEndpoint<BridgePairing>, PairingInstance {
  private volatile Side side;
  private volatile ListeningLink sockets;

  @Override
  public void start(EndpointHost<BridgePairing> host) throws Exception {
    EngineSideHost.View view = EngineSideHost.of(host);
    Side started = new Side(new EngineSideHost(view),
        host.settings().sideSettings(view.memory().share()), Clock.systemUTC());
    sockets = new ListeningLink(started);
    side = started;
    started.start();
  }

  @Override
  public WebSocketAnswer webSocket(HttpRequest upgrade) {
    ListeningLink taking = sockets;
    if (taking == null) {
      return WebSocketAnswer.refuse(HttpReply.text(503, "The pairing is starting: connect"
          + " again shortly."));
    }
    return WebSocketAnswer.accept(taking);
  }

  @Override
  public void handle(HttpRequest request, PendingReply reply) {
    reply.send(HttpReply.text(426, "A Bridge pairing takes WebSocket connections only."));
  }

  @Override
  public ServiceState state() {
    return EngineSideHost.state(side);
  }

  @Override
  public Side side() {
    Side running = side;
    if (running == null) {
      throw new MemberGone("The pairing is not running yet");
    }
    return running;
  }

  @Override
  public void stop() {
    Side running = side;
    side = null;
    sockets = null;
    if (running != null) {
      running.close();
    }
  }
}
