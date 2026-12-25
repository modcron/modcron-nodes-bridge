// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.bridge.side;

import com.modcron.node.Overloaded;
import java.lang.invoke.MethodHandle;
import java.lang.invoke.MethodHandles;
import java.lang.invoke.MethodType;

/**
 * Tells a refusal of working memory that is "never" (more than the server can ever give one node:
 * the same message is refused for ever, so the other side must give it up) from one that is "not
 * now" (others hold the memory: it may be sent again later).
 *
 * <p>A server on Node API 0.21 or later says it ({@code Overloaded.never()}); the plugin is built
 * on an older Node API, so the method is called only where the server has it. An older server says
 * it in its words only, {@link #EVER}.
 */
public final class Never {
  /**
   * What the engine's refusal says of an ask larger than it can ever give one node.
   *
   * <p>Words of the engine that released plugins read, so an interface: this version reads them on
   * a server before Node API 0.21, where they are the only sign of "never"; Bridge up to 0.7.0 and
   * the standard nodes up to 0.18.0 read only them. The engine keeps them until every reader is
   * released without them. {@code NeverTest} pins them.
   */
  static final String EVER = "can ever give one node";

  /** The start of what the other side is told of a message this server can never take. */
  public static final String TOO_LARGE = "Too large for this server: it will never be taken. ";

  private static final ClassValue<MethodHandle> NEVER = new ClassValue<>() {
    @Override
    protected MethodHandle computeValue(Class<?> type) {
      try {
        return MethodHandles.publicLookup().findVirtual(type, "never",
            MethodType.methodType(boolean.class)).asType(
                MethodType.methodType(boolean.class, Overloaded.class));
      } catch (NoSuchMethodException | IllegalAccessException e) {
        return null; // a server before Node API 0.21: its words tell
      }
    }
  };

  private Never() {}

  /**
   * {@return whether the refusal says the server can never give it}
   *
   * @param e the refusal
   */
  public static boolean said(Overloaded e) {
    MethodHandle never = NEVER.get(e.getClass());
    if (never != null) {
      try {
        return (boolean) never.invokeExact(e);
      } catch (RuntimeException | Error thrown) {
        throw thrown;
      } catch (Throwable unexpected) {
        throw new IllegalStateException(unexpected);
      }
    }
    String words = e.getMessage();
    return words != null && words.contains(EVER);
  }
}
