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
import java.time.LocalDate;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.util.Base64;
import java.util.Locale;
import java.util.Optional;

/**
 * A pairing's keys, kept in the pairing service's own secrets: this side's key pair, the other
 * side's pinned public key, and the pairing code this side made and holds open. A code pasted into
 * the service's settings is used once: pasting a new one makes a new key pair. After an unpairing
 * it keeps a note of who unpaired and when, until a new code pairs again.
 */
public final class PairingKeys implements Pairing {
  static final String OWN_KEY = "own-key";
  static final String OTHER_KEY = "other-key";
  static final String OPEN_CODE = "open-code";
  static final String PASTED = "pasted-code";
  /** What is kept of the last code spent: when, and a digest of its token (never the token). */
  static final String SPENT_CODE = "spent-code";
  /** Who unpaired and when: "{@code <epoch millis>}", then the other side's name when it did. */
  static final String UNPAIRED = "unpaired";

  private final OwnSecrets secrets;
  private final Clock clock;
  private final SecureRandom random;
  private final PairingCode pasted;
  /** Whether the pasted code is a new one that had already expired when it was read. */
  private boolean expired;
  /**
   * This side's own name, read when the words of a refused code name the side that made it (always
   * this side). Never kept as a secret: the engine blanks every secret value wherever it appears,
   * and a server's own name appears everywhere.
   */
  private final java.util.function.Supplier<String> ownName;
  /** Held while what is pinned is written, so that a late write cannot undo an Unpair. */
  private final Object pins;
  /** The mark of the pasted code these keys took, or null. */
  private String pastedMark;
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
    this(secrets, pastedCode, clock, random, () -> null);
  }

  /**
   * Makes one over the service's secrets, with this side's own name for the words of a refused
   * code.
   *
   * @param secrets the pairing service's own secrets
   * @param pastedCode the code pasted into the service's settings, or null or blank
   * @param clock the time
   * @param random for new keys
   * @param ownName this side's own name now, or a null name when unknown
   * @throws NodeError if the pasted code cannot be read, or the secrets cannot be written
   */
  public PairingKeys(OwnSecrets secrets, String pastedCode, Clock clock, SecureRandom random,
      java.util.function.Supplier<String> ownName) throws NodeError {
    this(secrets, pastedCode, clock, random, ownName, new Object());
  }

  /**
   * As above, for the keys a pairing makes one after another over the same secrets.
   *
   * @param pins the pairing's lock for writing what is pinned, the same for each of its keys
   */
  PairingKeys(OwnSecrets secrets, String pastedCode, Clock clock, SecureRandom random,
      java.util.function.Supplier<String> ownName, Object pins) throws NodeError {
    this.pins = pins;
    this.ownName = ownName;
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
      this.pastedMark = mark;
      if (mark.equals(secrets.get(PASTED).orElse(null))) {
        return; // the code taken before: however old, it changes nothing
      }
      if (this.pasted.isExpired(clock.instant())) {
        // known here, from the code's own time: it cannot pair, so it does not end a pairing
        expired = true;
      } else {
        // a new code: it ends the earlier pairing
        newKeys();
        secrets.delete(OTHER_KEY);
        secrets.delete(OPEN_CODE);
        secrets.delete(UNPAIRED);
        secrets.put(PASTED, mark);
      }
    }
  }

  /** {@return the code pasted into the settings, or null} */
  public PairingCode pasted() {
    return pasted;
  }

  /**
   * {@return why the pasted code cannot pair, known without asking the other side: it is a new code
   * and it has expired; empty otherwise (only the maker knows whether a code was used)}
   */
  public Optional<String> refusedPaste() {
    if (!expired) {
      return Optional.empty();
    }
    Instant expires = pasted.expires();
    Instant now = clock.instant();
    // the date only when the two differ in it, as a clock that is days wrong does
    DateTimeFormatter time = DateTimeFormatter.ofPattern(
        LocalDate.ofInstant(expires, ZoneOffset.UTC).equals(LocalDate.ofInstant(now, ZoneOffset.UTC))
            ? "HH:mm 'UTC'" : "yyyy-MM-dd HH:mm 'UTC'", Locale.ROOT).withZone(ZoneOffset.UTC);
    String maker = pasted.name().isBlank() ? "the side that made it" : "'" + pasted.name() + "'";
    return Optional.of(EXPIRED + time.format(expires) + " by this server's clock (now "
        + time.format(now) + "); make a new code on " + maker + ", or check this server's clock.");
  }

  private static final String EXPIRED = "This pairing code expired at ";

  /**
   * {@return the words of an expired code shortened for a status line; any other words as they are}
   *
   * @param words what {@link #refusedPaste} or the other side said
   */
  static String brief(String words) {
    if (!words.startsWith(EXPIRED) || words.indexOf(';') < 0) {
      return PairingWords.brief(words);
    }
    String when = words.substring("This pairing code".length(), words.indexOf(';'));
    // with two dates the line is over 120 characters, and its end, the way out, would be cut off
    if (words.startsWith("-", EXPIRED.length() + 4)) {
      when = when.replace(" by this server's clock", "");
    }
    return "Pairing code" + when + ": new code, or check the clock";
  }

  /** {@return whether there is neither a pinned key nor an open code to pair with} */
  boolean holdsNothing() {
    return !isPaired() && openCode().isEmpty();
  }

  /** {@return whether the other side's key is pinned} */
  public boolean isPaired() {
    // a pinned key with the note of an unpairing is an Unpair that did not finish: not paired
    return secrets.get(OTHER_KEY).isPresent() && unpaired().isEmpty();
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
    synchronized (pins) {
      return makeNew(address, name);
    }
  }

  private PairingCode makeNew(URI address, String name) throws NodeError {
    X25519KeyPair keys = newKeys();
    secrets.delete(OTHER_KEY);
    secrets.delete(UNPAIRED);
    PairingCode code = PairingCode.make(address, keys.publicKey(), name, clock.instant(), random);
    // only the code's expiry and a hash of its token are kept: the code itself goes to the maker
    secrets.put(OPEN_CODE, code.expires().toEpochMilli() + " " + hash(code.token()));
    return code;
  }

  /**
   * Ends the pairing: forgets the keys and any open code. Pairing again needs a new code.
   *
   * @throws NodeError if the secrets cannot be written
   */
  public void unpair() throws NodeError {
    forget(null);
  }

  /**
   * Keeps the note that this side unpaired, before it says so: the keys stay until {@link
   * #unpair}. Secrets that refuse writes refuse here, while nothing has changed yet.
   *
   * @throws NodeError if the secrets cannot be written
   */
  public void noteUnpairedHere() throws NodeError {
    synchronized (pins) {
      secrets.put(UNPAIRED, new Unpaired(null, clock.instant()).kept());
    }
  }

  /**
   * The other side said it has unpaired: ends the pairing here too, but only while its key is
   * still the pinned one (a connection of an earlier pairing must not end a newer one).
   *
   * @param otherStaticKey the key of the side that said so
   * @param otherName its name, kept in the note
   * @return whether this side unpaired now
   * @throws NodeError if the secrets cannot be written
   */
  public boolean unpairIfPinned(byte[] otherStaticKey, String otherName) throws NodeError {
    Optional<String> pinned = secrets.get(OTHER_KEY);
    if (pinned.isEmpty()
        || !pinned.get().equals(Base64.getEncoder().encodeToString(otherStaticKey))) {
      return false;
    }
    forget(otherName == null || otherName.isBlank() ? "the other side" : otherName);
    return true;
  }

  /**
   * {@return who unpaired this pairing and when, until a new code pairs again; empty when it was
   * never unpaired or has paired since}
   */
  public Optional<Unpaired> unpaired() {
    return secrets.get(UNPAIRED).flatMap(Unpaired::read);
  }

  /**
   * A note of an unpairing.
   *
   * @param by the other side's name when it unpaired, or null when this side did
   * @param at when
   */
  public record Unpaired(String by, Instant at) {
    static Optional<Unpaired> read(String kept) {
      String[] parts = kept.split(" ", 2);
      if (!parts[0].matches("[0-9]{1,19}")) {
        return Optional.empty();
      }
      return Optional.of(new Unpaired(parts.length == 2 ? parts[1] : null,
          Instant.ofEpochMilli(Long.parseLong(parts[0]))));
    }

    String kept() {
      return at.toEpochMilli() + (by == null ? "" : " " + by);
    }
  }

  private void forget(String by) throws NodeError {
    synchronized (pins) {
      secrets.put(UNPAIRED, new Unpaired(by, clock.instant()).kept());
      secrets.delete(OWN_KEY);
      secrets.delete(OTHER_KEY);
      secrets.delete(OPEN_CODE);
      synchronized (this) {
        cachedKeys = null;
        cachedFrom = null;
      }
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
    if (pinned.isPresent() && unpaired().isPresent()) {
      // unpaired here, its keys not removed yet: the old key is refused as any other
      return new Verdict.Refuse(PairingWords.NOT_PAIRED);
    }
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
    // after an unpairing the code pasted earlier is spent: pairing again needs a new one
    if (pasted != null && !expired && unpaired().isEmpty()) {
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
    String maker = maker();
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
    synchronized (pins) {
      return accept(otherStaticKey, otherHello);
    }
  }

  private String accept(byte[] otherStaticKey, Hello otherHello) {
    Optional<OpenCode> open = openCode();
    if (open.isEmpty() || !open.get().tokenMatches(otherHello.token())) {
      return refuseUnknown(otherStaticKey, otherHello);
    }
    if (open.get().isExpired(clock.instant())) {
      return PairingWords.usedOrExpired(maker());
    }
    try {
      secrets.put(OTHER_KEY, Base64.getEncoder().encodeToString(otherStaticKey));
      secrets.put(SPENT_CODE, clock.instant().toEpochMilli() + " "
          + SpentCode.ofToken(otherHello.token(), clock.instant()).digest());
      secrets.delete(OPEN_CODE);
      secrets.delete(UNPAIRED);
    } catch (NodeError e) {
      return "the other side cannot keep the pairing now: " + e.getMessage();
    }
    return null;
  }

  /** {@return the side that made the codes this side holds: this side itself, by its name} */
  private String maker() {
    String name = ownName.get();
    return name == null || name.isBlank() ? "the side that made it" : name;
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
    synchronized (pins) {
      if (unpaired().isPresent() || openCode().isPresent()
          || !secrets.get(PASTED).equals(Optional.ofNullable(pastedMark))) {
        // unpaired, or another code made or pasted, since the key check: this must not bring the
        // old pairing back
        return;
      }
      try {
        secrets.put(OTHER_KEY, Base64.getEncoder().encodeToString(otherStaticKey));
      } catch (NodeError e) {
        throw new IllegalStateException("cannot keep the other side's key: " + e.getMessage(), e);
      }
    }
  }

  /** {@return whether this is the key of the side paired with now} */
  boolean isPinned(byte[] otherStaticKey) {
    synchronized (pins) {
      return isPaired() && secrets.get(OTHER_KEY)
          .equals(Optional.of(Base64.getEncoder().encodeToString(otherStaticKey)));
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
