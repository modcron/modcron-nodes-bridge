// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.bridge;

import com.modcron.node.WebSocketConnection;
import java.time.Duration;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Executor;
import java.util.concurrent.TimeUnit;

/**
 * Closes one of the engine's WebSocket connections only once the other side has had what was
 * sent last. The engine queues what a node sends and sends a close at once, dropping what still
 * waits: a {@code bye} written just before the close (an Unpair's) would never arrive. So the close
 * waits for the other side's own, which comes as soon as it has read the {@code bye}, at most
 * {@link #WAIT}, on a thread of its own: never the caller's, so a stop or an engine thread does
 * not wait for it.
 */
final class FarClose {
  /** The longest a close waits for the other side's. */
  static final Duration WAIT = Duration.ofSeconds(2);

  private static final Executor CLOSER =
      task -> Thread.ofVirtual().name("modcron-bridge-close").start(task);

  private final CompletableFuture<Void> farClosed = new CompletableFuture<>();
  private final Duration wait;

  FarClose() {
    this(WAIT);
  }

  FarClose(Duration wait) {
    this.wait = wait;
  }

  /** The connection is closed: by the other side, or by the engine. */
  void closed() {
    farClosed.complete(null);
  }

  /**
   * Closes the connection once the other side has closed it, or after the wait.
   *
   * @param connection the connection
   * @param reason why, in words, for the other side
   */
  void close(WebSocketConnection connection, String reason) {
    if (farClosed.isDone()) {
      return;
    }
    var _ = farClosed.completeOnTimeout(null, wait.toMillis(), TimeUnit.MILLISECONDS)
        .thenRunAsync(() -> connection.close(1000, reason), CLOSER);
  }
}
