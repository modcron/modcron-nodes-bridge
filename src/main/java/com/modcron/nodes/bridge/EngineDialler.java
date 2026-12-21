// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.bridge;

import com.modcron.bridge.protocol.session.Dialler;
import com.modcron.bridge.protocol.session.Link;
import com.modcron.node.Registration;
import com.modcron.node.WebSocketConnection;
import com.modcron.node.WebSocketHandler;
import com.modcron.node.WebSocketSource;
import java.net.URI;
import java.nio.ByteBuffer;
import java.time.Duration;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * Opens a connecting pairing's WebSockets with the engine's client: each one takes its place in
 * the server's connections share (refused in words when it is full) and is closed by the engine
 * when the pairing stops. The protocol's connector keeps its backoff and its rules.
 */
final class EngineDialler implements Dialler {
  private final WebSocketSource sockets;
  private final Duration farCloseWait;

  EngineDialler(WebSocketSource sockets) {
    this(sockets, FarClose.WAIT);
  }

  /**
   * A dialler whose closes wait for the other side's close this long, in the background.
   *
   * @param sockets the engine's WebSockets
   * @param farCloseWait the longest a close waits for the other side's
   */
  EngineDialler(WebSocketSource sockets, Duration farCloseWait) {
    this.sockets = sockets;
    this.farCloseWait = farCloseWait;
  }

  @Override
  public CompletableFuture<Link> dial(URI address, Duration openTimeout, Inbound inbound) {
    CompletableFuture<Link> opening = new CompletableFuture<>();
    AtomicBoolean ended = new AtomicBoolean();
    FarClose farClose = new FarClose(farCloseWait);
    Registration registration = sockets.connect(address, Map.of(), new WebSocketHandler() {
      @Override
      public void opened(WebSocketConnection connection) {
        Link link = new Link() {
          @Override
          public CompletableFuture<Void> send(ByteBuffer message) {
            byte[] bytes = new byte[message.remaining()];
            message.get(bytes);
            return connection.send(bytes) ? CompletableFuture.completedFuture(null)
                : CompletableFuture.failedFuture(new IllegalStateException(
                    "the connection is closed"));
          }

          @Override
          public void close(String reason) {
            // what was sent last (a bye) is still queued: the socket is closed once the other
            // side has closed it (it has read the bye) or after the wait, in the background.
            // The connection is over for the session now: the connector dials again at once, not
            // after a wait for a close that a dead link never sends
            farClose.close(connection, reason);
            if (ended.compareAndSet(false, true)) {
              inbound.ended(reason);
            }
          }
        };
        if (!opening.complete(link)) {
          connection.close(1000, "given up");
        }
      }

      @Override
      public void binary(WebSocketConnection connection, byte[] data) {
        if (ended.get()) {
          return; // over for the session: what still arrives on it reaches nothing
        }
        if (data.length > MAX_MESSAGE_BYTES) {
          connection.close(1000, "a message larger than " + MAX_MESSAGE_BYTES + " bytes");
          return;
        }
        inbound.received(ByteBuffer.wrap(data));
      }

      @Override
      public void text(WebSocketConnection connection, String text) {
        connection.close(1000, "a bridge carries binary messages only");
      }

      @Override
      public void closed(WebSocketConnection connection, int code, String reason) {
        farClose.closed();
        String words = reason == null || reason.isBlank() ? "closed (" + code + ")" : reason;
        if (!opening.isDone()) {
          opening.completeExceptionally(new java.io.IOException("cannot connect: " + words));
        } else if (!opening.isCompletedExceptionally() && !opening.isCancelled()
            && ended.compareAndSet(false, true)) {
          inbound.ended(words);
        }
      }
    });
    var _ = opening.whenComplete((link, failure) -> {
      if (opening.isCancelled()) {
        registration.close();
      }
    });
    return opening;
  }
}
