// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.bridge;

import com.modcron.node.WebSocketConnection;
import java.lang.invoke.MethodHandle;
import java.lang.invoke.MethodHandles;
import java.lang.invoke.MethodType;
import java.util.concurrent.CompletableFuture;

/**
 * Sends one binary frame on one of the engine's WebSocket connections, and says in words why it
 * was not taken. The session ends on any frame not taken (a dropped frame breaks the encrypted
 * stream), so only the words differ.
 *
 * <p>A server on Node API 0.25 or later says why ({@code trySend}); the plugin is built on an older
 * Node API, so the method is called only where the server has it. Elsewhere, and where the server
 * cannot tell, a frame not taken reads as a closed connection.
 */
final class FrameSend {
  /** Why, when the connection is open and the server has no memory for the frame now. */
  private static final String BUSY = "the server has no memory to send now";

  /** {@code trySend(byte[])}, or null on a server before Node API 0.25. */
  private static final MethodHandle TRY_SEND = trySend();

  private FrameSend() {}

  /**
   * {@return the send, failed when the frame was not taken}
   *
   * @param connection the connection
   * @param frame the frame
   * @param closed the words for a connection that is closed
   */
  static CompletableFuture<Void> send(WebSocketConnection connection, byte[] frame,
      String closed) {
    // one call only: a send after a refused trySend could put the frame on the wire after all
    String result = TRY_SEND == null
        ? connection.send(frame) ? "QUEUED" : "NOT_OPEN"
        : tried(connection, frame);
    return result.equals("QUEUED") ? CompletableFuture.completedFuture(null)
        : CompletableFuture.failedFuture(
            new IllegalStateException(result.equals("NO_ROOM") ? BUSY : closed));
  }

  private static String tried(WebSocketConnection connection, byte[] frame) {
    try {
      return ((Enum<?>) (Object) TRY_SEND.invokeExact(connection, frame)).name();
    } catch (RuntimeException | Error thrown) {
      throw thrown;
    } catch (Throwable unexpected) {
      throw new IllegalStateException(unexpected);
    }
  }

  private static MethodHandle trySend() {
    try {
      Class<?> result = Class.forName("com.modcron.node.SendResult", false,
          WebSocketConnection.class.getClassLoader());
      return MethodHandles.publicLookup()
          .findVirtual(WebSocketConnection.class, "trySend",
              MethodType.methodType(result, byte[].class))
          .asType(MethodType.methodType(Object.class, WebSocketConnection.class, byte[].class));
    } catch (ClassNotFoundException | NoSuchMethodException | IllegalAccessException e) {
      return null;
    }
  }
}
