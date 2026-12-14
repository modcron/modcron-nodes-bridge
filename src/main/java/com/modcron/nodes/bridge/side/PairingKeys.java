// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.bridge.side;

import com.modcron.bridge.protocol.Frame.Hello;
import com.modcron.bridge.protocol.noise.X25519KeyPair;
import com.modcron.bridge.protocol.pairing.Fingerprint;
import com.modcron.bridge.protocol.pairing.PairingCode;
import com.modcron.bridge.protocol.pairing.PairingWords;
import com.modcron.bridge.protocol.pairing.SpentCode;
import com.modcron.bridge.protocol.session.Pairing;
import com.modcron.node.NodeError;
import com.modcron.node.OwnSecrets;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.SecureRandom;
import java.time.Clock;
import java.time.Instant;
import java.util.Base64;
import java.util.Optional;

/**
 * A pairing's keys, kept in the pairing service's own secrets: this side's key pair, the other
 * side's pinned public key, and the pairing code this side made and holds open. A code pasted into
 * the service's settings is used once: pasting a new one makes a new key pair.
 */
public final class PairingKeys implements Pairing {
  static final String OWN_KEY = "own-key";
  static final String OTHER_KEY = "other-key";
  static final String OPEN_CODE = "open-code";
  static final String PASTED = "pasted-code";
  /** What is kept of the last code spent: when, and a digest of its token (never the token). */
  static final String SPENT_CODE = "spent-code";
  /** The name this side put in the code it made: said where a new code is made. */
  static final String MAKER_NAME = "maker-name";

  private final OwnSecrets secrets;
  private final Clock clock;
  private final SecureRandom random;
  private final PairingCode pasted;
  private X25519KeyPair cachedKeys;
  private String cachedFrom;

  /**
   * Makes one over the service's secrets.
   *
   * @param secrets the pairing service's own secrets
   * @param pastedCode the code pasted into the service's settings, or null or blank
   * @param clock the time
   * @param random for new keys
   * @throws NodeError if the pasted code cannot be read, or the secrets cannot be written
   */
  public PairingKeys(OwnSecrets secrets, String pastedCode, Clock clock, SecureRandom random)
      throws NodeError {
    this.secrets = secrets;
    this.clock = clock;
    this.random = random;
    if (pastedCode == null || pastedCode.isBlank()) {
      this.pasted = null;
    } else {
      try {
        this.pasted = PairingCode.parse(pastedCode.strip());
      } catch (RuntimeException e) {
        throw new NodeError("The pairing code cannot be read: " + e.getMessage()
            + ". Paste it again, whole.");
      }
      String mark = hash(pastedCode.strip());
      if (!mark.equals(secrets.get(PASTED).orElse(null))) {
        // a new code: it ends the earlier pairing
        newKeys();
        secrets.delete(OTHER_KEY);
        secrets.delete(OPEN_CODE);
        secrets.put(PASTED, mark);
      }
    }
  }

  /** {@return the code pasted into the settings, or null} */
  public PairingCode pasted() {
    return pasted;
  }

  /** {@return whether the other side's key is pinned} */
  public boolean isPaired() {
    return secrets.get(OTHER_KEY).isPresent();
  }

  /** {@return the fingerprint of this side's key} */
  public String fingerprint() {
    return Fingerprint.of(ownKeys().publicKey());
  }

  /**
   * Makes a pairing code and holds it open for 10 minutes: this side becomes the maker, with a new
   * key pair; the earlier pairing ends.
   *
   * @param address this side's address when it listens, or null
   * @param name this side's name
   * @return the code, to paste on the other side
   * @throws NodeError if the secrets cannot be written
   */
  public PairingCode make(URI address, String name) throws NodeError {
    X25519KeyPair keys = newKeys();
    secrets.delete(OTHER_KEY);
    PairingCode code = PairingCode.make(address, keys.publicKey(), name, clock.instant(), random);
    // only the code's expiry and a hash of its token are kept: the code itself goes to the maker
    secrets.put(OPEN_CODE, code.expires().toEpochMilli() + " " + hash(code.token()));
    secrets.put(MAKER_NAME, name);
    return code;
  }

  /**
   * Ends the pairing: forgets the keys and any open code. Pairing again needs a new code.
   *
   * @throws NodeError if the secrets cannot be written
   */
  public void unpair() throws NodeError {
    secrets.delete(OWN_KEY);
    secrets.delete(OTHER_KEY);
    secrets.delete(OPEN_CODE);
    synchronized (this) {
      cachedKeys = null;
      cachedFrom = null;
    }
  }

  @Override
  public synchronized X25519KeyPair ownKeys() {
    Optional<String> stored = secrets.get(OWN_KEY);
    if (stored.isEmpty()) {
      try {
        return newKeys();
      } catch (NodeError e) {
        throw new IllegalStateException(e.getMessage(), e);
      }
    }
    if (!stored.get().equals(cachedFrom)) {
      cachedKeys = X25519KeyPair.fromPrivateKey(Base64.getDecoder().decode(stored.get()));
      cachedFrom = stored.get();
    }
    return cachedKeys;
  }

  private synchronized X25519KeyPair newKeys() throws NodeError {
    X25519KeyPair keys = X25519KeyPair.generate(random);
    String text = Base64.getEncoder().encodeToString(keys.privateKey());
    secrets.put(OWN_KEY, text);
    cachedKeys = keys;
    cachedFrom = text;
    return keys;
  }

  @Override
  public Verdict check(byte[] otherStaticKey) {
    Optional<String> pinned = secrets.get(OTHER_KEY);
    if (pinned.isPresent()) {
      return pinned.get().equals(Base64.getEncoder().encodeToString(otherStaticKey))
          ? new Verdict.Pinned()
          : unknownKey();
    }
    Optional<OpenCode> open = openCode();
    if (open.isPresent()) {
      // an expired code waits for the hello too: only its token says whether it was this code
      return open.get().isExpired(clock.instant()) ? new Verdict.Ask() : new Verdict.Make();
    }
    if (pasted != null) {
      if (!pasted.fingerprint().equals(Fingerprint.of(otherStaticKey))) {
        return new Verdict.Refuse("the other side's key does not match the pairing code: was the"
            + " code pasted for another side?");
      }
      return new Verdict.Paste(pasted.token());
    }
    return unknownKey();
  }

  /** A key this side does not hold: with a code to tell apart it waits for the hello, else refuses at once. */
  private Verdict unknownKey() {
    return spent().isPresent() ? new Verdict.Ask() : new Verdict.Refuse(PairingWords.NOT_PAIRED);
  }

  @Override
  public String refuseUnknown(byte[] otherStaticKey, Hello otherHello) {
    String token = otherHello.token();
    if (token == null) {
      return PairingWords.notPaired(otherHello.name());
    }
    String maker = secrets.get(MAKER_NAME).orElse("the side that made it");
    Optional<OpenCode> open = openCode();
    if (open.isPresent() && open.get().isExpired(clock.instant()) && open.get().tokenMatches(token)) {
      return PairingWords.usedOrExpired(maker);
    }
    if (spent().map(code -> code.matches(token, clock.instant())).orElse(false)) {
      return PairingWords.usedOrExpired(maker);
    }
    return PairingWords.notIssuedHere(maker);
  }

  @Override
  public String acceptToken(byte[] otherStaticKey, Hello otherHello) {
    Optional<OpenCode> open = openCode();
    if (open.isEmpty() || !open.get().tokenMatches(otherHello.token())) {
      return refuseUnknown(otherStaticKey, otherHello);
    }
    if (open.get().isExpired(clock.instant())) {
      return PairingWords.usedOrExpired(secrets.get(MAKER_NAME).orElse("the side that made it"));
    }
    try {
      secrets.put(OTHER_KEY, Base64.getEncoder().encodeToString(otherStaticKey));
      secrets.put(SPENT_CODE, clock.instant().toEpochMilli() + " "
          + SpentCode.ofToken(otherHello.token(), clock.instant()).digest());
      secrets.delete(OPEN_CODE);
    } catch (NodeError e) {
      return "the other side cannot keep the pairing now: " + e.getMessage();
    }
    return null;
  }

  private Optional<SpentCode> spent() {
    return secrets.get(SPENT_CODE).flatMap(kept -> {
      String[] parts = kept.split(" ", 2);
      if (parts.length != 2 || !parts[0].matches("[0-9]{1,19}")) {
        return Optional.empty();
      }
      SpentCode code = new SpentCode(parts[1], Instant.ofEpochMilli(Long.parseLong(parts[0])));
      return code.isKept(clock.instant()) ? Optional.of(code) : Optional.empty();
    });
  }

  @Override
  public void paired(byte[] otherStaticKey, Hello otherHello) {
    try {
      secrets.put(OTHER_KEY, Base64.getEncoder().encodeToString(otherStaticKey));
    } catch (NodeError e) {
      throw new IllegalStateException("cannot keep the other side's key: " + e.getMessage(), e);
    }
  }

  private Optional<OpenCode> openCode() {
    return secrets.get(OPEN_CODE).flatMap(OpenCode::read);
  }

  /** The code this side made and holds open, as kept: its expiry and a hash of its token. */
  private record OpenCode(Instant expires, String tokenHash) {
    static Optional<OpenCode> read(String kept) {
      String[] parts = kept.split(" ", 2);
      if (parts.length != 2 || !parts[0].matches("[0-9]{1,19}")) {
        return Optional.empty(); // a code kept by an earlier build: make a new one
      }
      return Optional.of(new OpenCode(Instant.ofEpochMilli(Long.parseLong(parts[0])), parts[1]));
    }

    boolean isExpired(Instant now) {
      return now.isAfter(expires);
    }

    boolean tokenMatches(String token) {
      return token != null && MessageDigest.isEqual(
          hash(token).getBytes(StandardCharsets.US_ASCII),
          tokenHash.getBytes(StandardCharsets.US_ASCII));
    }
  }

  private static String hash(String text) {
    try {
      byte[] digest = MessageDigest.getInstance("SHA-256")
          .digest(text.getBytes(StandardCharsets.UTF_8));
      return Base64.getUrlEncoder().withoutPadding().encodeToString(digest);
    } catch (java.security.NoSuchAlgorithmException e) {
      throw new IllegalStateException(e);
    }
  }
}
