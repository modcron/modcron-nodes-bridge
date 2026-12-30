// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.bridge.side;

import static org.assertj.core.api.Assertions.assertThat;

import com.modcron.bridge.protocol.Frame.Hello;
import com.modcron.bridge.protocol.Frame.Kind;
import com.modcron.bridge.protocol.noise.X25519KeyPair;
import com.modcron.bridge.protocol.pairing.PairingCode;
import com.modcron.bridge.protocol.session.Pairing;
import com.modcron.node.OwnSecrets;
import java.net.URI;
import java.security.SecureRandom;
import java.time.Clock;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.TreeMap;
import org.junit.jupiter.api.Test;

/**
 * A connection that was pairing with a pasted code writes the other side's key late: after an
 * Unpair, or after another code, it must not pin the old pairing again.
 */
class LatePinTest {
  private final SecureRandom random = new SecureRandom();
  private final X25519KeyPair maker = X25519KeyPair.generate(random);
  private final Hello hello = new Hello(1, Kind.SERVER, "id", "alpha", "test", 1, 1, null);

  @Test
  void afterAnUnpairNothingIsPinned() throws Exception {
    Secrets secrets = new Secrets();
    PairingKeys keys = pasting(secrets, code());
    keys.unpair();
    keys.paired(maker.publicKey(), hello);
    assertThat(secrets.get(PairingKeys.OTHER_KEY)).isEmpty();
    assertThat(keys.unpaired()).isPresent();
  }

  @Test
  void afterACodeMadeHereNothingIsPinned() throws Exception {
    Secrets secrets = new Secrets();
    PairingKeys keys = pasting(secrets, code());
    keys.make(null, "beta");
    keys.paired(maker.publicKey(), hello);
    assertThat(keys.isPaired()).isFalse();
  }

  @Test
  void afterAnotherPastedCodeNothingIsPinned() throws Exception {
    Secrets secrets = new Secrets();
    PairingKeys earlier = pasting(secrets, code());
    PairingKeys later = pasting(secrets, code());
    earlier.paired(maker.publicKey(), hello);
    assertThat(later.isPaired()).isFalse();
  }

  /** Keys made with a pasted code, its maker's key already checked. */
  private PairingKeys pasting(Secrets secrets, String code) throws Exception {
    PairingKeys keys = new PairingKeys(secrets, code, Clock.systemUTC(), random);
    assertThat(keys.check(maker.publicKey())).isInstanceOf(Pairing.Verdict.Paste.class);
    return keys;
  }

  private String code() {
    return PairingCode.make(URI.create("ws://127.0.0.1:1/bridge/x"), maker.publicKey(), "alpha",
        Clock.systemUTC().instant(), random).text();
  }

  /** A pairing's secrets, kept in memory. */
  private static final class Secrets implements OwnSecrets {
    private final Map<String, String> values = new TreeMap<>();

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
}
