// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.bridge.side;

import com.modcron.bridge.protocol.Chunk;
import com.modcron.bridge.protocol.Frame;
import com.modcron.bridge.protocol.Frame.Hello;
import com.modcron.bridge.protocol.Frame.Kind;
import com.modcron.bridge.protocol.FrameCodec;
import com.modcron.bridge.protocol.pairing.PairingCode;
import com.modcron.bridge.protocol.pairing.PairingWords;
import com.modcron.bridge.protocol.session.Connector;
import com.modcron.bridge.protocol.session.Dialler;
import com.modcron.bridge.protocol.session.Link;
import com.modcron.bridge.protocol.session.Session;
import com.modcron.bridge.protocol.session.SessionClosed;
import com.modcron.bridge.protocol.session.SessionListener;
import com.modcron.bridge.protocol.session.Timing;
import com.modcron.node.Choice;
import com.modcron.node.NodeError;
import java.io.IOException;
import java.net.URI;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.security.SecureRandom;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Optional;
import java.util.Map;
import java.util.Random;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

/**
 * One running pairing, listening or connecting: its connection to the other side, what it sends
 * for Bridge Out and Bridge Call nodes, what it hands to Bridge In nodes, and its state for Bridge
 * Status. It is the instance the engine runs for a Bridge pairing service (its link when it
 * connects, its endpoint when it listens).
 */
public final class Side implements AutoCloseable {
  /** Whether this side listens or connects. */
  public enum Role {
    /** Takes connections at {@code /bridge/<path>} on the flows listener. */
    LISTEN,
    /** Connects to the other side's address, and again whenever the connection is lost. */
    CONNECT
  }

  /**
   * How a side runs.
   *
   * @param role listen or connect
   * @param address connecting: the other side's address; listening: this side's own, as the
   *     other side reaches it (it goes into the pairing codes this side makes); may be null
   * @param pastedCode a pairing code the other side made, or null
   * @param maxMessageBytes the largest message this side takes
   * @param windowBytes the most unacknowledged bytes towards this side
   * @param timing liveness times
   * @param firstBusyWait the first wait after {@code busy}
   * @param firstBackoff connecting: the first wait before connecting again
   * @param disk where a test makes the disk refuse the side's own files; {@link Disk#AS_IS} else
   * @param maxMessageSet whether the operator set the largest message; unset, it follows what
   *     all the server's inboxes can hold together, and a refusal says so
   */
  public record Settings(Role role, URI address, String pastedCode, long maxMessageBytes,
      long windowBytes, Timing timing, Duration firstBusyWait, Duration firstBackoff, Disk disk,
      boolean maxMessageSet) {
    /**
     * {@return settings with the protocol's times}
     *
     * @param role listen or connect
     * @param address the address, as above
     * @param pastedCode a pasted code, or null
     * @param maxMessageBytes the largest message this side takes
     * @param maxMessageSet whether the operator set it
     * @param windowBytes the window towards this side
     */
    public static Settings of(Role role, URI address, String pastedCode, long maxMessageBytes,
        boolean maxMessageSet, long windowBytes) {
      return new Settings(role, address, pastedCode, maxMessageBytes, windowBytes, Timing.PROTOCOL,
          Duration.ofSeconds(1), Connector.FIRST_BACKOFF, Disk.AS_IS, maxMessageSet);
    }

    /**
     * {@return these settings with another window, for tests}
     *
     * @param newWindowBytes the window towards this side
     */
    public Settings window(long newWindowBytes) {
      return new Settings(role, address, pastedCode, maxMessageBytes, newWindowBytes, timing,
          firstBusyWait, firstBackoff, disk, maxMessageSet);
    }

    /**
     * {@return these settings with other times, for tests}
     *
     * @param newTiming liveness times
     * @param newFirstBusyWait the first wait after {@code busy}
     * @param newFirstBackoff the first wait before connecting again
     */
    public Settings times(Timing newTiming, Duration newFirstBusyWait, Duration newFirstBackoff) {
      return new Settings(role, address, pastedCode, maxMessageBytes, windowBytes, newTiming,
          newFirstBusyWait, newFirstBackoff, disk, maxMessageSet);
    }

    /**
     * {@return these settings with a disk that may refuse writes, for tests}
     *
     * @param newDisk the disk
     */
    public Settings disk(Disk newDisk) {
      return new Settings(role, address, pastedCode, maxMessageBytes, windowBytes, timing,
          firstBusyWait, firstBackoff, newDisk, maxMessageSet);
    }
  }

  /** The side's own files as the disk takes them: a test makes it refuse a write (a full disk). */
  @FunctionalInterface
  public interface Disk {
    /** The disk as it is. */
    Disk AS_IS = file -> {};

    /**
     * Called before each line is written to one of the side's own files.
     *
     * @param file the file's name, such as {@code taken.ids}
     * @throws java.io.IOException to refuse the write, as a full disk would
     */
    void beforeWrite(String file) throws java.io.IOException;
  }

  private static final String ADDRESS_FILE = "code-address";

  private static final String SOFTWARE = "modcron-nodes-bridge/"
      + (Side.class.getPackage().getImplementationVersion() == null ? "dev"
          : Side.class.getPackage().getImplementationVersion());

  private final SideHost host;
  private final Settings settings;
  private final Clock clock;
  private final SecureRandom random = new SecureRandom();
  private final ScheduledExecutorService scheduler;
  private final ExecutorService workers = Executors.newVirtualThreadPerTaskExecutor();
  private final Counts counts = new Counts();
  private final Map<UUID, Done> finished = new LinkedHashMap<>();
  private final Set<String> greeted = new HashSet<>();
  private volatile PairingKeys keys;
  /** The pasted code the keys were made with, stripped; null when none. */
  private volatile String keysCode;
  private String lastCodeProblem;
  /** Held while the pinned key is written, and while a connection that opened is said as up. */
  private final Object pins = new Object();
  private final IdBook seen;
  private final IdBook firstSent;
  private final Sending sending;
  private final Intake intake;
  private final Listener listener = new Listener();
  private volatile Connector connector;
  private volatile boolean closed;
  /** The host's dialler, kept open when dialling stops for an unpairing; closed with the side. */
  private final Dialler undialler;
  private final Dialler realDialler;
  private volatile Session current;
  private volatile Status status;
  private volatile Frame.Offers lastOffers;
  /** The connection {@link #lastOffers} came on: until the current one says, they are unknown. */
  private volatile Session offersCameOn;
  private volatile Frame.Offers ownOffers;
  /** The members' generation seen at the last tick, and the one the offers were last sent for. */
  private long seenGeneration;
  private long offeredGeneration;

  /**
   * Makes a side; {@link #start} starts it. A listening side then waits for {@link #accept}.
   *
   * @param host what the engine gives it
   * @param settings how it runs
   * @param clock the time
   * @throws NodeError if its keys or folder cannot be used, in words
   */
  public Side(SideHost host, Settings settings, Clock clock) throws NodeError {
    this.host = host;
    this.settings = settings;
    this.clock = clock;
    this.keys = new PairingKeys(host.secrets(), settings.pastedCode(), clock, random,
        host::serverName, pins);
    this.keysCode = stripped(settings.pastedCode());
    if (settings.role() == Role.CONNECT && address() == null) {
      throw new NodeError("Connecting needs the other side's address: give one, or paste a"
          + " pairing code that has one");
    }
    this.scheduler = Executors.newScheduledThreadPool(1, Thread.ofPlatform().daemon()
        .name("bridge-" + host.pairingName()).factory());
    Path data = host.data();
    keepAddress(keys);
    this.seen = IdBook.open(data.resolve("taken.ids"), Duration.ofHours(24), clock,
        settings.disk());
    this.firstSent = IdBook.open(data.resolve("sent.ids"), Duration.ofDays(2), clock,
        settings.disk());
    this.lastOffers = readOffers(data.resolve("offers.json"));
    this.sending = new Sending(clock, scheduler, firstSent, this::recorded,
        out -> host.offerAgain(out.memberId()), settings.firstBusyWait(), host.log()::warn);
    this.intake = new Intake(host, seen, sending, counts, workers,
        settings.maxMessageBytes(), settings.maxMessageSet(), clock);
    this.status = new Status(host.pairingName(), Status.State.STARTING, null, clock.instant(),
        null);
    Dialler dialler = host.dialler();
    this.realDialler = dialler;
    this.undialler = (address, openTimeout, inbound) -> dialler.dial(address, openTimeout,
        inbound);
    this.seenGeneration = host.membersGeneration();
    this.offeredGeneration = seenGeneration;
    var _ = scheduler.scheduleWithFixedDelay(this::tick, 1, 1, TimeUnit.SECONDS);
  }

  private URI address() {
    if (settings.address() != null) {
      return settings.address();
    }
    if (keys.refusedPaste().isPresent()) {
      // an expired code gives no address either: an earlier pairing goes on where it was
      Optional<URI> kept = keptAddress();
      if (kept.isPresent()) {
        return kept.get();
      }
    }
    return keys.pasted() != null ? keys.pasted().address() : null;
  }

  /** Keeps the address of the code pairing uses, for when a later code in its place has expired. */
  private void keepAddress(PairingKeys used) {
    if (used.refusedPaste().isPresent() || used.pasted() == null
        || used.pasted().address() == null) {
      return;
    }
    try {
      Files.writeString(host.data().resolve(ADDRESS_FILE), used.pasted().address().toString());
    } catch (IOException e) {
      host.log().warn("The address from the pairing code could not be kept: " + e.getMessage());
    }
  }

  private Optional<URI> keptAddress() {
    try {
      Path file = host.data().resolve(ADDRESS_FILE);
      return Files.exists(file) ? Optional.of(URI.create(Files.readString(file).strip()))
          : Optional.empty();
    } catch (IOException | IllegalArgumentException e) {
      host.log().warn("The address kept from the pairing code could not be read: "
          + e.getMessage());
      return Optional.empty();
    }
  }

  /**
   * Starts the side, once it can be reached by its nodes: a connecting side starts connecting,
   * and every Bridge Out and Bridge Call node has its handed-back messages offered again.
   */
  public void start() {
    Optional<PairingKeys.Unpaired> unpaired = keys.unpaired();
    Optional<String> refused = keys.refusedPaste();
    refused.ifPresent(this::cannotUse);
    if (refused.isPresent() && keys.holdsNothing()) {
      // nothing to pair with: said at once, and a connecting side does not dial
      status = new Status(host.pairingName(), Status.State.UNPAIRED, null, clock.instant(),
          refused.get());
    } else if (unpaired.isPresent()) {
      // unpaired before this start: still said, and a connecting side does not dial
      status = new Status(host.pairingName(), Status.State.UNPAIRED, null, unpaired.get().at(),
          unpairedWords(unpaired.get().by()));
    } else {
      dial();
    }
    showStatus();
    offerAgainToSenders();
  }

  /** A connecting side starts dialling, unless it already is. */
  private synchronized void dial() {
    if (settings.role() != Role.CONNECT || connector != null || closed) {
      return;
    }
    connector = new Connector(address(), this::connecting, scheduler, new Random(),
        undialler, settings.firstBackoff(),
        Connector.MAX_BACKOFF.compareTo(settings.firstBackoff()) > 0
            ? Connector.MAX_BACKOFF : settings.firstBackoff(), Connector.OPEN_TIMEOUT);
    connector.start();
  }

  /**
   * A connecting side that holds neither a pinned key nor a pairing code stops dialling: no
   * connection could pair. It dials again when a code is made here, or when a new code is pasted
   * into its settings (checked each second).
   */
  private synchronized void stopDialling() {
    Connector running = connector;
    connector = null;
    if (running != null) {
      running.close();
    }
  }

  /** The words of an unpaired pairing: who unpaired it, and how to pair again. */
  static String unpairedWords(String by) {
    return (by == null ? "Unpaired here" : "'" + by + "' unpaired this pairing")
        + ": make a new pairing code to pair again";
  }

  /** Has every Bridge Out and Bridge Call node offered its handed-back messages again. */
  private void offerAgainToSenders() {
    for (String sender : host.senders()) {
      host.offerAgain(sender);
    }
  }

  /** {@return this side's hello, with the server's name as it is now: a rename shows at once} */
  private Hello hello() {
    return new Hello(Session.PROTOCOL_VERSION, Kind.SERVER, host.serverId(), host.serverName(),
        SOFTWARE, settings.maxMessageBytes(), settings.windowBytes(), null);
  }

  private Session connecting(Link link) {
    return Session.connecting(link, keys, listener, hello(), settings.timing(), scheduler,
        random);
  }

  /**
   * A listening side's new connection: starts its session. Whatever hosts the WebSocket hands
   * each binary message to {@link Session#received} and the closing to {@link
   * Session#linkClosed}.
   *
   * @param link the connection just accepted
   * @return its session
   */
  public Session accept(Link link) {
    return Session.listening(link, keys, listener, hello(), settings.timing(), scheduler,
        random);
  }

  public Settings settings() {
    return settings;
  }

  public String serverId() {
    return host.serverId();
  }

  public String serverName() {
    return host.serverName();
  }

  public String pairingName() {
    return host.pairingName();
  }

  // for Bridge Out and Bridge Call
  /**
   * Takes a message to send. It is sent once the other side is up and offers its name, and kept
   * until acknowledged; the node keeps it in its inbox and asks {@link #finishedFor} when nudged.
   * Giving a message it holds already changes nothing.
   *
   * @param out the message
   * @return null when taken to send; an outcome when it cannot be sent at all
   */
  public Outcome send(Outgoing out) {
    // held first: a message is recorded as finished before it is let go, so one let go is found
    if (sending.holds(out.id())) {
      return null;
    }
    synchronized (finished) {
      if (finished.containsKey(out.id())) {
        return null;
      }
    }
    if (out.isCall() && !out.deadline().isAfter(clock.instant())) {
      return new Outcome.Failed("no answer within the time limit: not sent, withdrawn");
    }
    try {
      FrameCodec.requireJsonWithinLimit(Sending.frame(out, clock),
          "the message");
    } catch (IllegalArgumentException e) {
      return new Outcome.Failed("too large: " + e.getMessage());
    }
    long size = out.bytes();
    long theirs = sending.otherMaxMessageBytes();
    long ours = settings.maxMessageBytes();
    if (size > theirs && theirs <= ours) {
      return new Outcome.Failed("too large: " + Sizes.mb(size) + "; " + otherName()
          + " takes at most " + Sizes.mb(theirs) + ". To send it, raise the largest message in "
          + otherName() + "'s pairing.");
    }
    if (size > ours) {
      return new Outcome.Failed("too large: " + Sizes.mb(size) + "; this side takes and sends at"
          + " most " + Sizes.mb(ours) + (settings.maxMessageSet()
              ? ", its pairing's largest message. To send it, raise that setting."
              : ", what all the inboxes of this server can hold together, as its pairing's"
                  + " largest message is empty. To send it, set the largest message in this"
                  + " pairing."));
    }
    // only what the other side said on this connection: a name it took on since the last one is
    // not refused in the moment before it says so again
    Session now = current;
    Frame.Offers offers = isUp() && now != null && offersCameOn == now ? lastOffers : null;
    if (offers != null && !offers.takes(out.to())) {
      return new Outcome.Failed(sending.nothingTakes(out.to()));
    }
    sending.submit(out);
    return null;
  }

  /**
   * A message whose outcome is known, for its node to take from its inbox.
   *
   * @param memberId the node
   * @param localId its id in the node's inbox
   * @param id its id on the wire
   * @param outcome what became of it
   */
  public record Done(String memberId, String localId, UUID id, Outcome outcome) {}

  /**
   * {@return the messages of a node whose outcome is known, once each, in the order they became
   * known}
   *
   * @param memberId the node
   */
  public List<Done> finishedFor(String memberId) {
    synchronized (finished) {
      List<Done> list = new ArrayList<>();
      for (var it = finished.entrySet().iterator(); it.hasNext(); ) {
        Map.Entry<UUID, Done> e = it.next();
        if (e.getValue().memberId().equals(memberId)) {
          list.add(e.getValue());
          it.remove();
        }
      }
      return list;
    }
  }

  /**
   * {@return whether a message is held to send, waiting or on its way}
   *
   * @param id its id
   */
  public boolean holds(UUID id) {
    return sending.holds(id);
  }

  /** A message was dropped because the other side was offline. */
  public void dropped() {
    counts.dropped.incrementAndGet();
  }

  /** A message left by an error output without being sent. */
  public void failedHere() {
    counts.failed.incrementAndGet();
  }

  private void recorded(Outgoing out, Outcome outcome) {
    if (outcome instanceof Outcome.Failed) {
      counts.failed.incrementAndGet();
    } else {
      counts.sent.incrementAndGet();
    }
    synchronized (finished) {
      finished.put(out.id(), new Done(out.memberId(), out.localId(), out.id(), outcome));
    }
  }

  // state
  /** {@return whether connected, both hellos passed} */
  public boolean isUp() {
    Session session = current;
    return session != null && session.isOpen();
  }

  public Status status() {
    return status;
  }

  /** {@return the counts, with how many wait} */
  public Map<String, Long> counts() {
    return counts.asMap(sending.waiting());
  }

  /** {@return what the other side last said it takes and sends, or null if it never said} */
  public Frame.Offers lastOffers() {
    return lastOffers;
  }

  /**
   * The live choices of a node field whose choices come from the pairing ({@code optionsFrom =
   * "service"}): for {@code to}, the names the other side takes; for {@code name}, the names it
   * sends (an app's events). While the other side is offline, the last it said.
   *
   * @param field the field
   * @return the choices, with their descriptions
   */
  public List<Choice> choices(String field) {
    Frame.Offers offers = lastOffers;
    if (offers == null) {
      return List.of();
    }
    return switch (field) {
      case "to" -> offers.takes().stream()
          .map(t -> new Choice(t.name(), t.name(), describe(t.description(), t.answers())))
          .toList();
      case "name" -> offers.sends().stream()
          .map(s -> new Choice(s.name(), s.name(), describe(s.description(), false)))
          .toList();
      default -> List.of();
    };
  }

  private static String describe(String description, boolean answers) {
    String words = description == null ? "" : description;
    return answers ? (words.isEmpty() ? "answers" : words + " (answers)") : words;
  }

  /** {@return the other side's name, as far as known} */
  public String otherName() {
    String known = knownOtherName();
    return known != null ? known : "the other side";
  }

  /** {@return the other side's name, or null while it never said one (it never connected)} */
  public String knownOtherName() {
    Status.OtherSide other = status.otherSide();
    return other != null ? other.name() : null;
  }

  /**
   * The members changed: offers are sent again, and a new Bridge Status hears the state now.
   */
  public void membersChanged() {
    sendOffers(current);
    Status now = status;
    List<String> watchers = host.watchers();
    synchronized (greeted) {
      greeted.retainAll(watchers);
      for (String watcher : watchers) {
        if (greeted.add(watcher)) {
          sendState(watcher, now);
        }
      }
    }
  }

  private void changed(Status next) {
    status = next;
    for (String watcher : host.watchers()) {
      synchronized (greeted) {
        greeted.add(watcher);
      }
      sendState(watcher, next);
    }
    showStatus();
  }

  /** Orders the states sent to Bridge Status nodes, and guards {@link #owedStates}. */
  private final Object stateSends = new Object();

  /**
   * Per Bridge Status node, the latest state it did not take now (busy, switched off, just
   * redeployed), with the node's name: offered again every second until it takes it.
   */
  private final Map<String, Owed> owedStates = new HashMap<>();

  /** A state a Bridge Status node did not take yet, and the node's name for the log. */
  private record Owed(Status state, String node) {}

  /**
   * Sends a state to a Bridge Status node. One it does not take now stays owed, the latest only,
   * and is said once per run of refusals; when it gets through after them, that is said too.
   */
  private void sendState(String watcher, Status state) {
    synchronized (stateSends) {
      Owed before = owedStates.get(watcher);
      try {
        boolean taken = host.emitStatus(watcher, state);
        owedStates.remove(watcher);
        if (taken && before != null) {
          host.log().info("Bridge Status '" + before.node()
              + "' took the state, after it was refused");
        }
      } catch (StatusRefused e) {
        owedStates.put(watcher, new Owed(state, e.node()));
        if (before == null) {
          host.log().warn("Bridge Status '" + e.node() + "' did not take the state: "
              + e.getMessage() + "; it is offered again every second until it takes it");
        }
      }
    }
  }

  /** Offers each owed state again; a node no longer among the members drops its own. */
  private void sendOwedStates() {
    synchronized (stateSends) {
      if (owedStates.isEmpty()) {
        return;
      }
      owedStates.keySet().retainAll(host.watchers());
      for (Map.Entry<String, Owed> owed : List.copyOf(owedStates.entrySet())) {
        sendState(owed.getKey(), owed.getValue().state());
      }
    }
  }

  /**
   * Each second: the status line, and a nudge again for any node with outcomes it has not taken
   * yet. A nudge is refused while the node's nudged message still waits (offerAgain says false);
   * this makes sure a refused one is never the last.
   */
  private void tick() {
    // a throw would end the scheduled tick for good: each hook is kept apart and said
    try {
      pairAgainOnANewCode();
    } catch (RuntimeException e) {
      host.log().warn("Pairing again on the pasted code did not finish; trying again in a"
          + " second: " + cause(e));
    }
    try {
      offerAgainWhenMembersChanged();
    } catch (RuntimeException e) {
      host.log().warn("What this side offers was not sent again after the nodes changed; trying"
          + " again in a second: " + cause(e));
    }
    try {
      sendOwedStates();
    } catch (RuntimeException e) {
      host.log().warn("The states Bridge Status nodes did not take were not offered again;"
          + " trying again in a second: " + cause(e));
    }
    showStatus();
    java.util.Set<String> owed = new java.util.LinkedHashSet<>();
    synchronized (finished) {
      for (Done done : finished.values()) {
        owed.add(done.memberId());
      }
    }
    for (String member : owed) {
      host.offerAgain(member);
    }
  }

  /**
   * The engine says nothing when a node of this pairing is added or removed while it runs (a
   * deploy does not start the pairing again): its members' generation moves. Once it has held
   * still for a tick (a deploy may change several nodes), the offers go again, so a Bridge In
   * added while up takes messages and a removed one is no longer offered; a new Bridge Status
   * hears the state now.
   */
  private void offerAgainWhenMembersChanged() {
    long now;
    try {
      now = host.membersGeneration();
    } catch (RuntimeException e) {
      return; // read again on the next tick
    }
    if (now != seenGeneration) {
      seenGeneration = now;
      return;
    }
    if (now != offeredGeneration) {
      membersChanged();
      offeredGeneration = now; // only once sent: a throw tries again on the next tick
    }
  }

  /** Orders the status line's writes: each one says the state as it is when it is written. */
  private final Object statusLine = new Object();

  private void showStatus() {
    // computed and written under one lock: a line computed before a change, by the tick, can
    // never be written after the line of the change
    synchronized (statusLine) {
      host.statusText(statusText());
    }
  }

  /** {@return the pairing's status line now, at most 120 characters} */
  public String statusText() {
    Status now = status;
    int waiting = sending.waiting();
    String text = switch (now.state()) {
      case UP -> "Up: " + now.otherSide().name() + (waiting > 0 ? ", " + waiting + " waiting" : "");
      case STARTING -> settings.role() == Role.LISTEN && !keys.isPaired()
          ? "Waiting for the other side to pair" : "Starting";
      case UNPAIRED -> PairingKeys.brief(now.reason());
      case DOWN -> now.reason() != null && !PairingWords.brief(now.reason()).equals(now.reason())
          ? PairingWords.brief(now.reason())
          : (now.otherSide() == null ? "The other side" : now.otherSide().name())
          + " offline for " + ago(now.since()) + ", " + waiting + " waiting"
          + (now.reason() == null ? "" : ": " + now.reason());
    };
    return text.length() > 120 ? text.substring(0, 119) + "…" : text;
  }

  private String ago(Instant since) {
    long seconds = Math.max(0, Duration.between(since, clock.instant()).toSeconds());
    if (seconds < 60) {
      return seconds + " s";
    }
    if (seconds < 3600) {
      return seconds / 60 + " min";
    }
    return seconds / 3600 + " h " + seconds % 3600 / 60 + " min";
  }

  // pairing
  /** Says once, while the words stay the same, that a pasted code cannot be used. */
  private void cannotUse(String why) {
    if (!why.equals(lastCodeProblem)) {
      lastCodeProblem = why;
      host.log().warn("The pasted pairing code cannot be used: " + why
          + " The pairing stays as it was.");
    }
  }

  /** {@return the cause in words: the exception's message, its kind only when it has none} */
  static String cause(RuntimeException e) {
    String words = e.getMessage();
    return words == null || words.isBlank() ? "an unexpected " + e.getClass().getSimpleName()
        : words;
  }

  /** {@return words as one sentence: a capital first, a full stop last} */
  static String sentence(String words) {
    String w = words == null || words.isBlank() ? "it cannot be used" : words.strip();
    w = Character.toUpperCase(w.charAt(0)) + w.substring(1);
    return w.endsWith(".") ? w : w + ".";
  }

  private static String stripped(String code) {
    return code == null || code.isBlank() ? null : code.strip();
  }

  /**
   * A connecting side whose settings now hold a pairing code other than the one its keys were
   * made with pairs again with it, as a restart would, without one: the engine keeps the code as
   * a secret and does not start the pairing again when only a secret changes. What waits to be
   * sent stays and goes on the new pairing. The same code (also with other spaces around it) or
   * no code changes nothing.
   */
  private void pairAgainOnANewCode() {
    if (settings.role() != Role.CONNECT || closed) {
      return;
    }
    String now;
    try {
      now = stripped(host.pastedCodeNow());
    } catch (RuntimeException e) {
      return; // settings that cannot be read now: the next tick reads them again
    }
    if (now == null || now.equals(keysCode)) {
      return;
    }
    boolean refusedHere = false;
    String nothingLeft = null;
    synchronized (this) {
      if (closed || now.equals(keysCode)) {
        return;
      }
      PairingKeys next;
      try {
        // read first, for the parser's own words: what is wrong with the code, and the cure
        PairingCode.parse(now);
      } catch (RuntimeException e) {
        String what = sentence(e.getMessage());
        // the cure once: the parser's words may already say to copy it again
        cannotUse(what.contains(" again") ? what : what + " Paste it again, whole.");
        return;
      }
      try {
        next = new PairingKeys(host.secrets(), now, clock, random, host::serverName, pins);
      } catch (NodeError | RuntimeException e) {
        cannotUse(sentence(e.getMessage()));
        return;
      }
      lastCodeProblem = null;
      Optional<String> refused = next.refusedPaste();
      if (refused.isPresent()) {
        refusedHere = true;
        keysCode = now;
        cannotUse(refused.get());
        if (keys.holdsNothing()) {
          keys = next;
          stopDialling();
          nothingLeft = refused.get();
        }
      } else {
        keys = next;
        keysCode = now;
        keepAddress(next);
        host.log().info("A new pairing code was pasted: pairing again with "
            + (next.pasted().name() == null ? "the side that made it" : "'" + next.pasted().name()
                + "'") + ".");
        stopDialling();
      }
    }
    if (refusedHere) {
      // no new pairing: an earlier one goes on as it was
      if (nothingLeft != null) {
        changed(new Status(host.pairingName(), Status.State.UNPAIRED, null, clock.instant(),
            nothingLeft));
      }
      return;
    }
    try {
      Session session = current;
      if (session != null) {
        session.close("a new pairing code was pasted here: pairing again");
      }
      if (status.state() == Status.State.UNPAIRED) {
        changed(new Status(host.pairingName(), Status.State.STARTING, null, clock.instant(),
            null));
      }
    } finally {
      dial(); // the new keys are kept: dialling must not depend on what came before
    }
  }

  /**
   * Makes a pairing code, held open 10 minutes; the earlier pairing ends and its connection
   * closes.
   *
   * @return the code
   * @throws NodeError if the keys cannot be kept
   */
  public PairingCode makeCode() throws NodeError {
    URI address = settings.role() == Role.LISTEN ? settings.address() : null;
    PairingCode code = keys.make(address, host.serverName());
    Session session = current;
    if (session != null) {
      session.close("this side made a new pairing code: pair again");
    }
    if (status.state() == Status.State.UNPAIRED) {
      changed(new Status(host.pairingName(), Status.State.STARTING, null, clock.instant(), null));
    }
    dial();
    return code;
  }

  /**
   * Ends the pairing. A connected other side is told first ({@code bye} with {@code unpaired}),
   * so that it unpairs too; then the keys go, and a connecting side stops dialling.
   *
   * @throws NodeError if the unpairing cannot be kept: when the note cannot be written, nothing was
   *     said and the pairing stays; when the keys cannot be dropped after the {@code bye}, the other
   *     side has unpaired and this side shows unpaired once started again
   */
  public void unpair() throws NodeError {
    // the note goes first: secrets that refuse writes refuse here, before anything is said. An
    // Unpair that did not finish has written it already: Unpair again only removes the keys
    if (keys.unpaired().filter(u -> u.by() == null).isEmpty()) {
      keys.noteUnpairedHere();
    }
    Session session = current;
    if (session != null && session.isOpen()) {
      session.closeUnpaired(unpairedBye());
    }
    try {
      keys.unpair();
    } catch (NodeError e) {
      // the other side may have been told already, and the note is kept: unpaired here all the
      // same (the keys are refused while the note stands), and the Unpair answers that it did not
      // finish; Unpair again removes the keys and says nothing more
      unpairedHere(session);
      throw new UnpairNotFinished(unpairedNotFinished(e.getMessage()), e);
    }
    unpairedHere(session);
  }

  /** The bye of a connection closed because this side unpaired. */
  private String unpairedBye() {
    return "'" + host.serverName() + "' unpaired this pairing: make a new pairing code to pair"
        + " again";
  }

  private void unpairedHere(Session session) {
    if (session != null) {
      session.close("unpaired here");
    }
    stopDialling();
    synchronized (pins) {
      changed(new Status(host.pairingName(), Status.State.UNPAIRED, status.otherSide(),
          clock.instant(), unpairedWords(null)));
    }
  }

  /**
   * {@return the words of an Unpair that ended the pairing here but could not remove this side's
   * keys yet}
   *
   * @param cause why they could not be removed, in words
   */
  static String unpairedNotFinished(String cause) {
    return "Unpaired here, but this side's keys are not removed yet: " + sentence(cause)
        + " Unpair again to remove them.";
  }

  /** An Unpair that ended the pairing here but could not remove this side's keys yet. */
  public static final class UnpairNotFinished extends NodeError {
    private static final long serialVersionUID = 1L;

    UnpairNotFinished(String words, Throwable cause) {
      super(words, cause);
    }
  }

  /**
   * Drops the connection at once, as a network failure would; a connecting side connects again
   * after its backoff.
   */
  public void cut() {
    if (connector != null) {
      connector.cut();
      return;
    }
    Session session = current;
    if (session != null) {
      session.close("the connection was cut");
    }
  }

  /** {@return whether the other side's key is pinned} */
  public boolean isPaired() {
    return keys.isPaired();
  }

  // the connection
  private void sendOffers(Session session) {
    List<Frame.Take> takes = host.takers().stream()
        .map(t -> new Frame.Take(t.name(), t.description(), true, t.example()))
        .distinct().toList();
    Frame.Offers offers = new Frame.Offers(takes, List.of());
    ownOffers = offers;
    if (session != null && session.isOpen()) {
      try {
        session.send(offers);
      } catch (SessionClosed e) {
        // sent again on the next connection
      }
    }
  }

  private static final String REPLACED = "replaced by a newer connection";

  private final class Listener implements SessionListener {
    @Override
    public void opened(Session session, Hello other) {
      // its key was checked at the handshake: an Unpair, or a new code, may have come since.
      // Looked at again, and made current only if it still holds, under the lock an Unpair writes
      // its note under: an Unpair before this finds the note here, one after it finds the
      // connection and tells it. So a connection of an ended pairing is never current, not even
      // for a moment
      Session older;
      boolean pinned;
      synchronized (pins) {
        pinned = keys.isPinned(session.otherStaticKey());
        older = current;
        if (pinned) {
          current = session;
        }
      }
      if (closed) {
        // stopped while this connection's handshake was under way: close() did not see it, so it
        // is closed here and the other side connects again to the pairing that runs now
        session.close("this side is stopping");
        return;
      }
      if (!pinned) {
        notPinnedAnyMore(session, older);
        return;
      }
      if (older != null && older != session) {
        host.log().info("A newer connection from " + other.name() + " replaced the one before;"
            + " what was in flight goes again on it");
        older.close(REPLACED);
      }
      if (connector != null) {
        connector.opened();
      }
      sending.attach(session);
      sendOffers(session);
      synchronized (pins) {
        if (!session.isOpen() || current != session
            || !keys.isPinned(session.otherStaticKey())) {
          return; // closed meanwhile (an Unpair, a newer connection): its close said what is so
        }
        Status.OtherSide from = new Status.OtherSide(other.kind().wire(), other.name(), other.id());
        if (status.state() == Status.State.UP) {
          // each up has its down, also when the pairing was never without a connection: the
          // close of the connection replaced says nothing
          changed(new Status(host.pairingName(), Status.State.DOWN, from, clock.instant(),
              REPLACED));
        }
        changed(new Status(host.pairingName(), Status.State.UP, from, clock.instant(), null));
      }
      offerAgainToSenders();
    }

    /** A connection whose pairing ended while it was opening: never up, and told why. */
    private void notPinnedAnyMore(Session session, Session older) {
      boolean unpairedHere = keys.unpaired().filter(u -> u.by() == null).isPresent();
      // an earlier connection goes too only if its key is no longer the pinned one either
      boolean olderEnded = older != null && older != session
          && !keys.isPinned(older.otherStaticKey());
      for (Session ended : olderEnded ? List.of(session, older) : List.of(session)) {
        if (unpairedHere) {
          ended.closeUnpaired(unpairedBye());
        } else {
          ended.close("the pairing this connection was made with has ended here");
        }
      }
    }

    @Override
    public Refusal beforeRead(Session session, byte[] json) {
      return intake.beforeRead(session, json);
    }

    @Override
    public void refused(Session session, UUID id, Refusal refusal) {
      intake.refused(session, id, refusal);
    }

    @Override
    public void frame(Session session, Frame frame) {
      intake.read(session, frame);
      switch (frame) {
        case Frame.Offers offers -> {
          lastOffers = offers;
          offersCameOn = session;
          writeOffers(offers);
          sending.offers(offers);
        }
        case Frame.Ack ack -> sending.ack(session, ack);
        case Frame.Msg m -> intake.frame(session, m);
        case Frame.Answer a -> intake.frame(session, a);
        case Frame.Withdraw w -> intake.frame(session, w);
        default -> {
          // hello, bye, ping and pong are the session's
        }
      }
    }

    @Override
    public void chunk(Session session, Chunk chunk) {
      intake.chunk(session, chunk);
    }

    @Override
    public void closed(Session session, String reason) {
      intake.closed(session);
      sending.detach(session);
      if (session.otherSideUnpaired() && unpairedByTheOtherSide(session)) {
        return;
      }
      if (current == session) {
        current = null;
      } else if (current != null) {
        return; // an older or failed connection beside one that is up
      }
      if (status.state() == Status.State.UNPAIRED) {
        return; // unpaired stays said: a connection closing, or a knock refused, does not change it
      }
      Status before = status;
      Status.OtherSide other = session.otherHello() != null
          ? new Status.OtherSide(session.otherHello().kind().wire(), session.otherHello().name(),
              session.otherHello().id())
          : before.otherSide();
      if (before.state() == Status.State.UP || before.reason() == null
          || !before.reason().equals(reason)) {
        if (reason != null && !PairingWords.brief(reason).equals(reason)) {
          // the pairing code was refused: only the other side could know
          host.log().warn(reason);
        }
        changed(new Status(host.pairingName(), Status.State.DOWN, other,
            before.state() == Status.State.DOWN ? before.since() : clock.instant(), reason));
      }
    }
  }

  /**
   * The other side said, over this open session, that it unpaired: unpairs here too while its key
   * is still the pinned one, stops dialling and says so.
   *
   * @return whether this side unpaired now
   */
  private boolean unpairedByTheOtherSide(Session session) {
    Hello other = session.otherHello();
    try {
      if (!keys.unpairIfPinned(session.otherStaticKey(), other.name())) {
        return false;
      }
    } catch (NodeError e) {
      host.log().warn("The other side unpaired, but this side cannot drop its keys: "
          + e.getMessage());
      return false;
    }
    if (current == session) {
      current = null;
    }
    stopDialling();
    host.log().info("'" + other.name() + "' unpaired this pairing: make a new pairing code to"
        + " pair again.");
    changed(new Status(host.pairingName(), Status.State.UNPAIRED,
        new Status.OtherSide(other.kind().wire(), other.name(), other.id()), clock.instant(),
        unpairedWords(other.name())));
    return true;
  }

  // the other side's offers, kept for when it is offline
  private Frame.Offers readOffers(Path file) {
    try {
      return Files.exists(file) ? FrameCodec.mapper().readValue(file.toFile(), Frame.Offers.class)
          : null;
    } catch (RuntimeException e) {
      host.log().warn("The other side's last offers could not be read: " + e.getMessage());
      return null;
    }
  }

  private void writeOffers(Frame.Offers offers) {
    Path file = host.data().resolve("offers.json");
    Path next = host.data().resolve("offers.json.new");
    try {
      Files.write(next, FrameCodec.mapper().writeValueAsBytes(offers));
      Files.move(next, file, StandardCopyOption.REPLACE_EXISTING, StandardCopyOption.ATOMIC_MOVE);
    } catch (IOException | RuntimeException e) {
      host.log().warn("The other side's offers could not be kept: " + e.getMessage());
    }
  }

  Frame.Offers ownOffers() {
    return ownOffers;
  }

  @Override
  public void close() {
    synchronized (this) {
      closed = true;
    }
    stopDialling();
    realDialler.close();
    Session session = current;
    if (session != null) {
      session.close("this side is stopping");
    }
    sending.close();
    workers.shutdown();
    try {
      workers.awaitTermination(5, TimeUnit.SECONDS);
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
    }
    scheduler.shutdownNow();
    seen.close();
    firstSent.close();
  }
}
