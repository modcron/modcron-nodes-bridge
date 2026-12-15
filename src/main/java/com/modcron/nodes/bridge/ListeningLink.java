// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.bridge;

import com.modcron.bridge.protocol.session.Link;
import com.modcron.bridge.protocol.session.Session;
import com.modcron.node.WebSocketConnection;
import com.modcron.node.WebSocketHandler;
import com.modcron.nodes.bridge.side.Side;
import java.nio.ByteBuffer;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;

/**
 * The listening side's WebSockets at {@code /bridge/<path>}: each connection the endpoint accepts
 * becomes a session of the pairing's side. Binary messages only; a text message closes the
 * connection.
 */
public final class ListeningLink implements WebSocketHandler {
  private final Side side;
  private final Map<String, Session> sessions = new ConcurrentHashMap<>();
  private final Map<String, FarClose> closes = new ConcurrentHashMap<>();

  /**
   * Makes one for a side.
   *
   * @param side the listening side
   */
  public ListeningLink(Side side) {
    this.side = side;
  }

  @Override
  public void opened(WebSocketConnection connection) {
    FarClose farClose = new FarClose();
    closes.put(connection.id(), farClose);
    sessions.put(connection.id(), side.accept(new Link() {
      @Override
      public CompletableFuture<Void> send(ByteBuffer message) {
        byte[] bytes = new byte[message.remaining()];
        message.get(bytes);
        return connection.send(bytes) ? CompletableFuture.completedFuture(null)
            : CompletableFuture.failedFuture(new IllegalStateException("the connection closed"));
      }

      @Override
      public void close(String reason) {
        // what was sent last (a bye) is still queued: the other side closes once it has it
        farClose.close(connection, reason);
      }
    }));
  }

  @Override
  public void binary(WebSocketConnection connection, byte[] data) {
    Session session = sessions.get(connection.id());
    if (session != null) {
      session.received(ByteBuffer.wrap(data));
    }
  }

  @Override
  public void text(WebSocketConnection connection, String text) {
    Session session = sessions.get(connection.id());
    if (session != null) {
      session.close("a bridge carries binary messages only");
    }
  }

  @Override
  public void closed(WebSocketConnection connection, int code, String reason) {
    FarClose farClose = closes.remove(connection.id());
    if (farClose != null) {
      farClose.closed();
    }
    Session session = sessions.remove(connection.id());
    if (session != null) {
      session.linkClosed(reason);
    }
  }
}
