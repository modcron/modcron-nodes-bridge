// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.bridge.standin;

import com.modcron.node.OwnSecrets;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.TreeMap;
import tools.jackson.core.type.TypeReference;
import tools.jackson.databind.json.JsonMapper;

/** A service's own secrets as the stand-in engine keeps them: one JSON file, kept across a restart. */
final class FileSecrets implements OwnSecrets {
  private static final JsonMapper JSON = JsonMapper.builder().build();

  private final Path file;
  private final Map<String, String> values;

  FileSecrets(Path file) {
    this.file = file;
    try {
      this.values = Files.exists(file)
          ? new TreeMap<>(JSON.readValue(file.toFile(), new TypeReference<Map<String, String>>() {}))
          : new TreeMap<>();
    } catch (RuntimeException e) {
      throw new IllegalStateException("cannot read " + file, e);
    }
  }

  @Override
  public synchronized Optional<String> get(String name) {
    return Optional.ofNullable(values.get(name));
  }

  @Override
  public synchronized void put(String name, String value) {
    values.put(name, value);
    save();
  }

  @Override
  public synchronized boolean delete(String name) {
    boolean had = values.remove(name) != null;
    if (had) {
      save();
    }
    return had;
  }

  @Override
  public synchronized List<String> names() {
    return List.copyOf(values.keySet());
  }

  private void save() {
    try {
      Files.createDirectories(file.getParent());
      Path next = file.resolveSibling(file.getFileName() + ".new");
      Files.write(next, JSON.writeValueAsBytes(values));
      Files.move(next, file, StandardCopyOption.REPLACE_EXISTING, StandardCopyOption.ATOMIC_MOVE);
    } catch (IOException e) {
      throw new UncheckedIOException(e);
    }
  }
}
