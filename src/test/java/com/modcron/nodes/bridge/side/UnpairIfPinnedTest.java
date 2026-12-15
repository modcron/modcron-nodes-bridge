// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.bridge.side;

import static org.assertj.core.api.Assertions.assertThat;

import com.modcron.bridge.protocol.noise.X25519KeyPair;
import com.modcron.node.OwnSecrets;
import java.security.SecureRandom;
import java.time.Clock;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.TreeMap;
import org.junit.jupiter.api.Test;

/**
 * An unpairing said over a connection counts only from the pinned key: a connection of an earlier
 * pairing, whose key is no longer pinned, must not end the newer one.
 */
class UnpairIfPinnedTest {
  private static final SecureRandom RANDOM = new SecureRandom();

  /** A service's own secrets, in memory. */
  private static final class Secrets implements OwnSecrets {
    final Map<String, String> values = new TreeMap<>();

    @Override
    public Optional<String> get(String name) {
      return Optional.ofNullable(values.get(name));
    }

    @Override
    public void put(String name, String value) {
      values.put(name, value);
    }

    @Override
    public boolean delete(String name) {
      return values.remove(name) != null;
    }

    @Override
    public List<String> names() {
      return List.copyOf(values.keySet());
    }
  }

  @Test
  void anUnpairingSaidFromAKeyThatIsNotPinnedIsIgnored() throws Exception {
    Secrets secrets = new Secrets();
    PairingKeys keys = new PairingKeys(secrets, null, Clock.systemUTC(), RANDOM);
    byte[] pinned = X25519KeyPair.generate(RANDOM).publicKey();
    byte[] earlier = X25519KeyPair.generate(RANDOM).publicKey();
    keys.paired(pinned, null);
    Map<String, String> before = Map.copyOf(secrets.values);

    assertThat(keys.unpairIfPinned(earlier, "earlier-app")).isFalse();
    assertThat(keys.isPaired()).isTrue();
    assertThat(keys.unpaired()).isEmpty();
    assertThat(secrets.values).isEqualTo(before);
  }

  @Test
  void anUnpairingSaidFromThePinnedKeyUnpairsAndNotesWho() throws Exception {
    Secrets secrets = new Secrets();
    PairingKeys keys = new PairingKeys(secrets, null, Clock.systemUTC(), RANDOM);
    byte[] pinned = X25519KeyPair.generate(RANDOM).publicKey();
    keys.paired(pinned, null);

    assertThat(keys.unpairIfPinned(pinned, "test-app")).isTrue();
    assertThat(keys.isPaired()).isFalse();
    assertThat(keys.unpaired()).map(PairingKeys.Unpaired::by).contains("test-app");
  }
}
