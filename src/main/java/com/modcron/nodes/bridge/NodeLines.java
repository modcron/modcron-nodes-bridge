// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.bridge;

import com.modcron.node.NodeError;
import com.modcron.node.NodeHost;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.function.BiConsumer;

/**
 * Every Bridge node's status line says its pairing's state ("Up: alpha", "alpha offline for 4
 * min, 120 waiting", or why the other side was refused), refreshed once a second while the node
 * runs. The line is the node's {@code statusText} (Node API 0.9's {@code NodeHost.statusText});
 * until the engine has it, tests put a stand-in's in its place with {@link #use}.
 */
public final class NodeLines {
  private static final Map<NodeHost<?>, String> WATCHED = new ConcurrentHashMap<>();
  private static volatile BiConsumer<NodeHost<?>, String> show = (host, text) -> {};
  private static ScheduledExecutorService refresher;

  private NodeLines() {}

  /**
   * Puts another way to show a node's line in place (a stand-in engine's, in tests).
   *
   * @param shower what shows a line
   */
  public static void use(BiConsumer<NodeHost<?>, String> shower) {
    show = shower;
  }

  /**
   * Starts showing a node's pairing's state in its line.
   *
   * @param host the node's host
   * @param pairing the pairing's name
   */
  static synchronized void watch(NodeHost<?> host, String pairing) {
    WATCHED.put(host, pairing == null ? "" : pairing);
    if (refresher == null) {
      refresher = Executors.newSingleThreadScheduledExecutor(Thread.ofPlatform().daemon()
          .name("bridge-node-lines").factory());
      var _ = refresher.scheduleWithFixedDelay(NodeLines::refresh, 0, 1, TimeUnit.SECONDS);
    }
    refresh(host, WATCHED.get(host));
  }

  /**
   * Stops showing a node's line: it stopped.
   *
   * @param host the node's host
   */
  static synchronized void unwatch(NodeHost<?> host) {
    WATCHED.remove(host);
    if (WATCHED.isEmpty() && refresher != null) {
      refresher.shutdownNow();
      refresher = null;
    }
  }

  private static void refresh() {
    WATCHED.forEach(NodeLines::refresh);
  }

  private static void refresh(NodeHost<?> host, String pairing) {
    String text;
    try {
      text = Pairings.current().side(host, pairing).statusText();
    } catch (NodeError e) {
      text = e.getMessage();
    } catch (RuntimeException e) {
      text = "The pairing's state cannot be read: " + e.getMessage();
    }
    show.accept(host, text);
  }
}
