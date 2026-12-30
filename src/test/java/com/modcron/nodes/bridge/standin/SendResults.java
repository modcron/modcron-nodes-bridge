// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.bridge.standin;

import com.modcron.node.WebSocketConnection;
import java.lang.reflect.InvocationHandler;
import java.lang.reflect.Proxy;
import java.util.function.Supplier;

/**
 * A connection that takes no frame when told: on Node API 0.25 or later its {@code trySend}
 * answers as told, made without naming the result type, which tests built on an older Node API
 * cannot; before that its {@code send} answers false.
 */
public final class SendResults {
  private SendResults() {}

  /** {@return the {@code SendResult} type, or null on a Node API before 0.25} */
  public static Class<?> type() {
    try {
      return Class.forName("com.modcron.node.SendResult", false,
          WebSocketConnection.class.getClassLoader());
    } catch (ClassNotFoundException e) {
      return null;
    }
  }

  /**
   * {@return the connection, refusing frames while there is a refusal, and otherwise as it is}
   *
   * @param connection the connection
   * @param refusal the name of the {@code SendResult} to answer, or null; without {@code
   *     SendResult} any name makes {@code send} answer false
   */
  public static WebSocketConnection connection(WebSocketConnection connection,
      Supplier<String> refusal) {
    InvocationHandler answering = (proxy, method, args) -> {
      if (!method.getName().equals("trySend") || !(args[0] instanceof byte[] frame)) {
        // with trySend, send stays as it is: a second send after a refused trySend must show
        if (method.getName().equals("send") && type() == null && refusal.get() != null) {
          return false;
        }
        return method.invoke(connection, args);
      }
      String refused = refusal.get();
      String result = refused != null ? refused : connection.send(frame) ? "QUEUED" : "NOT_OPEN";
      for (Object constant : type().getEnumConstants()) {
        if (((Enum<?>) constant).name().equals(result)) {
          return constant;
        }
      }
      throw new IllegalArgumentException(result);
    };
    return (WebSocketConnection) Proxy.newProxyInstance(
        WebSocketConnection.class.getClassLoader(), new Class<?>[] {WebSocketConnection.class},
        answering);
  }
}
