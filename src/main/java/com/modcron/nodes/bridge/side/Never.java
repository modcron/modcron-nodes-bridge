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
  /** What the engine's refusal says of an ask larger than it can ever give one node. */
  static final String EVER = "can ever give one node";

  /** The start of what the other side is told of a message this server can never take. */
  public static final String TOO_LARGE = "Too large for this server: it will never be taken. ";

  private static final java.util.regex.Pattern HEAP = java.util.regex.Pattern.compile(
      "\\s*\\(heap [^)]*\\)");

  /**
   * {@return what the other side is told of a refusal the server says is for ever: the server's
   * fact, without the size of its heap (not the other side's to know) or a closing full stop}
   *
   * @param e the refusal
   */
  public static String tooLarge(Overloaded e) {
    String fact = HEAP.matcher(e.fact()).replaceAll("").strip();
    if (fact.endsWith(".")) {
      fact = fact.substring(0, fact.length() - 1);
    }
    return TOO_LARGE + fact;
  }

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
