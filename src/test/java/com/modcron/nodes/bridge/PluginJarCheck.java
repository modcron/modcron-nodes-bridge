// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.bridge;

import static org.assertj.core.api.Assertions.assertThat;

import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.jar.Attributes;
import java.util.jar.JarFile;
import java.util.zip.ZipEntry;
import org.junit.jupiter.api.Test;

/**
 * Reads the built plugin jar back (run by the build after packaging, not with the other tests):
 * its manifest says the versions the build used, the Bridge library's among them, and the
 * protocol is inside under the plugin's own package.
 */
class PluginJarCheck {

  private static String property(String name) {
    String value = System.getProperty(name);
    assertThat(value).as("system property " + name).isNotBlank();
    return value;
  }

  @Test
  void theJarSaysTheVersionsItWasBuiltWith() throws IOException {
    Path jar = Path.of(property("plugin.jar"));
    assertThat(jar).exists();
    try (JarFile file = new JarFile(jar.toFile())) {
      Attributes manifest = file.getManifest().getMainAttributes();
      assertThat(manifest.getValue("Modcron-Plugin-Version")).isEqualTo(property("plugin.version"));
      assertThat(manifest.getValue("Modcron-Node-API-Version"))
          .isEqualTo(property("node-api.version"));
      assertThat(manifest.getValue("Modcron-Bridge-Library-Version"))
          .isEqualTo(property("bridge.version"));
      assertThat(text(file, "META-INF/modcron/node-api-version").strip())
          .isEqualTo(property("node-api.version"));
      assertThat(text(file, "META-INF/modcron/node-types"))
          .contains("com.modcron.nodes.bridge.package-info");
      assertThat(file.getEntry("com/modcron/nodes/bridge/shaded/protocol/Frame.class")).isNotNull();
      assertThat(file.getEntry("com/modcron/bridge/protocol/Frame.class")).isNull();
    }
  }

  private static String text(JarFile file, String name) throws IOException {
    ZipEntry entry = file.getEntry(name);
    assertThat(entry).as(name).isNotNull();
    try (InputStream in = file.getInputStream(entry)) {
      return new String(in.readAllBytes(), StandardCharsets.UTF_8);
    }
  }
}
