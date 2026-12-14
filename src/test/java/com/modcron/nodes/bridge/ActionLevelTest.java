// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.bridge;

import static org.assertj.core.api.Assertions.assertThat;

import com.modcron.node.ActionLevel;
import com.modcron.node.ControlAction;
import com.modcron.node.NodeType;
import java.lang.reflect.Method;
import java.net.URL;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Map;
import java.util.TreeMap;
import java.util.stream.Stream;
import org.junit.jupiter.api.Test;

/**
 * Who may press a Bridge node's actions: Make pairing code answers a secret, so it needs a key that
 * may configure; Unpair drops the pairing's own keys, so it needs what changing a credential needs
 * (as the server's secrets page does). Neither is open to a key that may only operate.
 */
class ActionLevelTest {

  @Test
  void everyBridgeNodesActionsHaveTheirLevel() throws Exception {
    Map<String, Map<String, ActionLevel>> found = new TreeMap<>();
    for (Class<?> type : nodeTypes()) {
      Map<String, ActionLevel> actions = new TreeMap<>();
      for (Method m : type.getMethods()) {
        ControlAction a = m.getAnnotation(ControlAction.class);
        if (a != null) {
          actions.put(a.value(), a.level());
        }
      }
      found.put(type.getSimpleName(), actions);
    }
    // A new action fails here until someone decides its level.
    Map<String, ActionLevel> pairing =
        Map.of("make-pairing-code", ActionLevel.CONFIGURE, "unpair", ActionLevel.CREDENTIAL_UPKEEP);
    assertThat(found).containsOnlyKeys("BridgeCall", "BridgeIn", "BridgeOut", "BridgeStatus");
    found.forEach((node, actions) -> assertThat(actions).as(node).isEqualTo(pairing));
  }

  /** Every class of the plugin's package that declares a node type, read from the classes. */
  private static Class<?>[] nodeTypes() throws Exception {
    String pkg = ActionLevelTest.class.getPackageName();
    // the plugin's own classes, not the tests' (both have this package)
    URL classes = BridgeIn.class.getProtectionDomain().getCodeSource().getLocation();
    Path dir = Path.of(classes.toURI()).resolve(pkg.replace('.', '/'));
    assertThat(dir).isDirectory();
    try (Stream<Path> files = Files.list(dir)) {
      return files.map(p -> p.getFileName().toString())
          .filter(n -> n.endsWith(".class") && !n.contains("$"))
          .map(n -> load(pkg + "." + n.substring(0, n.length() - ".class".length())))
          .filter(c -> c.isAnnotationPresent(NodeType.class))
          .toArray(Class<?>[]::new);
    }
  }

  private static Class<?> load(String name) {
    try {
      return Class.forName(name, false, ActionLevelTest.class.getClassLoader());
    } catch (ClassNotFoundException e) {
      throw new IllegalStateException(e);
    }
  }
}
