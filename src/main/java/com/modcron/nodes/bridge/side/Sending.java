// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.bridge.side;

import com.modcron.bridge.protocol.Chunk;
import com.modcron.bridge.protocol.Frame;
import com.modcron.bridge.protocol.Frame.Ack;
import com.modcron.bridge.protocol.FrameCodec;
import com.modcron.bridge.protocol.session.Session;
import com.modcron.bridge.protocol.session.SessionClosed;
import java.nio.ByteBuffer;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.UUID;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.function.BiConsumer;

/**
 * The sending half of a pairing: the messages Bridge Out and Bridge Call nodes gave it, and the
 * answers of this side's Bridge In nodes, go out in order per name, within the window, to names the
 * other side offers. Each is kept until acknowledged and sent again on the next connection; the
 * message itself stays in its node's inbox meanwhile. One thread sends; acknowledgements come in
 * on the session's thread.
 */
final class Sending implements AutoCloseable {
  /** The lane of answers: never held by offers. */
  static final String ANSWERS = "";
  /** How long a caller waits for the word on its withdrawal. */
  static final Duration WITHDRAW_GRACE = Duration.ofSeconds(2);
  /** A message first sent this long ago and still unacknowledged is given up. */
  static final Duration GIVE_UP_AFTER = Duration.ofHours(24);

  private static final long ITEM_OVERHEAD_BYTES = 512;
  private static final Duration MOST_BUSY_WAIT = Duration.ofSeconds(30);

  private final Clock clock;
  private final ScheduledExecutorService scheduler;
  private final IdBook firstSent;
  private final java.util.function.Consumer<String> warn;
  private volatile String lastWarning;
  private final BiConsumer<Outgoing, Outcome> recorded;
  private final java.util.function.Consumer<Outgoing> finished;
  private final Duration firstBusyWait;
  private final Map<String, Lane> lanes = new LinkedHashMap<>();
  private final Map<UUID, Item> items = new HashMap<>();
  private final Thread sender;
  private long nextSeq;
  private int nextLane;
  private Session session;
  private String otherName = "the other side";
  /** Whether the other side said its name: it connected at least once. */
  private boolean otherNameKnown;
  private boolean otherIsServer;
  private Frame.Offers offers;
  private long window;
  private long otherMaxMessageBytes = Long.MAX_VALUE;
  private long inFlightBytes;
  private Instant lastSweep = Instant.MIN;
  private boolean closed;

  private static final class Lane {
    final String name;
    final TreeMap<Long, Item> waiting = new TreeMap<>();
    final TreeMap<Long, Item> inFlight = new TreeMap<>();
    long holdUntilNanos;
    /** The message whose busy answer set the hold: once it is taken, the hold ends. */
    long heldFor = -1;
    Duration busyWait;
    boolean unknownName;

    Lane(String name, Duration firstBusyWait) {
      this.name = name;
      this.busyWait = firstBusyWait;
    }
  }

  /** A message or an answer on its way. */
  private static final class Item {
    final UUID id;
    final long seq;
    final String lane;
    final long bytes;
    final Outgoing out;
    final Frame.Answer answer;
    final List<Attached> answerAttachments;
    boolean inFlight;
    boolean taken;
    boolean withdrawing;
    ScheduledFuture<?> timer;

    Item(UUID id, long seq, String lane, long bytes, Outgoing out, Frame.Answer answer,
        List<Attached> answerAttachments) {
      this.id = id;
      this.seq = seq;
      this.lane = lane;
      this.bytes = bytes;
      this.out = out;
      this.answer = answer;
      this.answerAttachments = answerAttachments;
    }

    boolean isCall() {
      return out != null && out.isCall();
    }

    List<Attached> attachments() {
      return out != null ? out.attachments() : answerAttachments;
    }
  }

  /**
   * Starts the sending thread.
   *
   * @param clock the time
   * @param scheduler for call deadlines and the busy wait
   * @param firstSent when each message was first sent, kept across a restart
   * @param recorded told the outcome of each message, once, while it is let go (under this
   *     sending's lock, so it is never both let go and not yet recorded): must be quick
   * @param finished told afterwards, outside the lock, that a message's outcome is known
   * @param firstBusyWait the first wait after {@code busy} (protocol: 1 s)
   * @param warn the pairing's log, for what it cannot keep on disk
   */
  Sending(Clock clock, ScheduledExecutorService scheduler, IdBook firstSent,
      BiConsumer<Outgoing, Outcome> recorded, java.util.function.Consumer<Outgoing> finished,
      Duration firstBusyWait, java.util.function.Consumer<String> warn) {
    this.warn = warn;
    this.clock = clock;
    this.scheduler = scheduler;
    this.firstSent = firstSent;
    this.recorded = recorded;
    this.finished = finished;
    this.firstBusyWait = firstBusyWait;
    this.sender = Thread.ofVirtual().name("bridge-sender").start(this::sendLoop);
  }

  /**
   * Takes a message to send; a message it holds already is left as it is.
   *
   * @param out the message
   * @return false if it was held already
   */
  synchronized boolean submit(Outgoing out) {
    if (items.containsKey(out.id())) {
      return false;
    }
    Item item = new Item(out.id(), nextSeq++, out.to(), out.bytes() + ITEM_OVERHEAD_BYTES, out,
        null, List.of());
    items.put(item.id, item);
    lane(item.lane).waiting.put(item.seq, item);
    if (out.isCall()) {
      long delay = Duration.between(clock.instant(), out.deadline()).toNanos();
      item.timer = scheduler.schedule(() -> deadline(item.id), Math.max(0, delay),
          TimeUnit.NANOSECONDS);
    }
    notifyAll();
    return true;
  }

  /**
   * Takes an answer of this side's to send, kept until acknowledged.
   *
   * @param answer the answer
   * @param attachments its attachments
   */
  synchronized void submitAnswer(Frame.Answer answer, List<Attached> attachments) {
    long bytes = answer.payload().toString().length() + ITEM_OVERHEAD_BYTES;
    for (Attached a : attachments) {
      bytes += a.size();
    }
    Item item = new Item(answer.id(), nextSeq++, ANSWERS, bytes, null, answer, attachments);
    items.put(item.id, item);
    lane(ANSWERS).waiting.put(item.seq, item);
    notifyAll();
  }

  /**
   * {@return whether a message is held, waiting or on its way}
   *
   * @param id its id
   */
  synchronized boolean holds(UUID id) {
    return items.containsKey(id);
  }

  /** {@return how many messages and answers wait for their acknowledgement} */
  synchronized int waiting() {
    return items.size();
  }

  /** {@return the bytes on their way now} */
  synchronized long inFlightBytes() {
    return inFlightBytes;
  }

  /**
   * A session opened: send on it.
   *
   * @param newSession the session
   */
  void attach(Session newSession) {
    List<Runnable> after = new ArrayList<>();
    synchronized (this) {
      if (session != null && session != newSession) {
        // the session was replaced before its closing was told: what it had in flight goes
        // again on the new one, ahead of newer messages
        requeueInFlight(after);
      }
      session = newSession;
      otherName = newSession.otherHello().name();
      otherNameKnown = true;
      otherIsServer = newSession.otherHello().kind() == Frame.Kind.SERVER;
      offers = null;
      window = newSession.windowBytes();
      otherMaxMessageBytes = newSession.otherHello().maxMessageBytes();
      inFlightBytes = 0;
      notifyAll();
    }
    after.forEach(Runnable::run);
  }

  /** {@return the largest message the other side takes, as it last said} */
  synchronized long otherMaxMessageBytes() {
    return otherMaxMessageBytes;
  }

  /**
   * The session closed: what was in flight waits again, in order.
   *
   * @param oldSession the session that closed
   */
  void detach(Session oldSession) {
    List<Runnable> after = new ArrayList<>();
    synchronized (this) {
      if (session != oldSession) {
        return;
      }
      session = null;
      offers = null;
      requeueInFlight(after);
      notifyAll();
    }
    after.forEach(Runnable::run);
  }

  /** What was in flight waits again, in order; a call being withdrawn ends. */
  private void requeueInFlight(List<Runnable> after) {
    inFlightBytes = 0;
    for (Lane lane : lanes.values()) {
      for (Item item : new ArrayList<>(lane.inFlight.values())) {
        lane.inFlight.remove(item.seq);
        item.inFlight = false;
        if (item.withdrawing) {
          after.add(end(item, withdrawn(item, "no word from " + otherName
              + " before the connection closed")));
        } else {
          lane.waiting.put(item.seq, item);
        }
      }
    }
  }

  /**
   * The other side said what it takes: names it no longer takes fail, in words.
   *
   * @param newOffers its offers
   */
  void offers(Frame.Offers newOffers) {
    List<Runnable> after = new ArrayList<>();
    synchronized (this) {
      offers = newOffers;
      for (Lane lane : lanes.values()) {
        if (lane.name.equals(ANSWERS)) {
          continue;
        }
        if (newOffers.takes(lane.name)) {
          lane.unknownName = false;
        } else {
          for (Item item : new ArrayList<>(lane.waiting.values())) {
            lane.waiting.remove(item.seq);
            after.add(end(item, new Outcome.Failed(nothingTakes(lane.name))));
          }
        }
      }
      notifyAll();
    }
    after.forEach(Runnable::run);
  }

  /**
   * {@return the words for a name the other side does not take}
   *
   * @param name the name
   */
  synchronized String nothingTakes(String name) {
    return otherName + " has nothing that takes '" + name + "'";
  }

  /**
   * An acknowledgement arrived.
   *
   * @param from the session it came on
   * @param ack the acknowledgement
   */
  void ack(Session from, Ack ack) {
    Runnable after = null;
    synchronized (this) {
      if (from != session) {
        return;
      }
      Item item = items.get(ack.id());
      if (item == null || !item.inFlight) {
        return;
      }
      Lane lane = lanes.get(item.lane);
      lane.inFlight.remove(item.seq);
      item.inFlight = false;
      inFlightBytes -= item.bytes;
      switch (ack.result()) {
        case TAKEN, REPEAT -> {
          lane.busyWait = firstBusyWait;
          if (lane.heldFor == item.seq) {
            lane.holdUntilNanos = 0; // the message the lane waited for is in: the rest may go
            lane.heldFor = -1;
          }
          after = taken(item);
        }
        case BUSY, UNKNOWN_NAME -> {
          if (item.withdrawing) {
            after = end(item, withdrawn(item, "not taken (" + ack.result().wire() + ")"));
          } else {
            holdBack(lane, item, ack.result() == Frame.Result.UNKNOWN_NAME);
          }
        }
        case EXPIRED -> after = end(item, new Outcome.Failed("no answer within "
            + limit(item) + ": withdrawn, never handed on"));
        case TOO_LARGE, REFUSED -> after = end(item, new Outcome.Failed(
            ack.words() == null ? ack.result().wire() : ack.words()));
      }
      notifyAll();
    }
    if (after != null) {
      after.run();
    }
  }

  /**
   * An answer to one of this side's calls arrived.
   *
   * @param answer the answer
   * @param attachments its attachments
   */
  void answer(Frame.Answer answer, List<Attached> attachments) {
    Runnable after = null;
    synchronized (this) {
      Item item = items.get(answer.callId());
      if (item == null || !item.isCall()) {
        return;
      }
      // an answer means the call was taken, even if its acknowledgement was lost
      Lane lane = lanes.get(item.lane);
      if (lane.inFlight.remove(item.seq) != null) {
        inFlightBytes -= item.bytes;
      }
      lane.waiting.remove(item.seq);
      item.inFlight = false;
      after = end(item, answer.error() != null
          ? new Outcome.Failed(otherName + ": " + answer.error())
          : new Outcome.Answered(answer.payload(), answer.tags(), attachments));
      notifyAll();
    }
    after.run();
  }

  private Runnable taken(Item item) {
    if (!item.isCall()) {
      return end(item, item.out == null ? null : new Outcome.Taken());
    }
    if (item.withdrawing) {
      return end(item, new Outcome.Failed(takenNoAnswer(item)));
    }
    item.taken = true;
    return null;
  }

  /** Forgets an item; returns what tells its node, to run outside the lock. */
  private Runnable end(Item item, Outcome outcome) {
    items.remove(item.id);
    Lane lane = lanes.get(item.lane);
    lane.waiting.remove(item.seq);
    if (lane.inFlight.remove(item.seq) != null) {
      inFlightBytes -= item.bytes;
    }
    if (item.timer != null) {
      item.timer.cancel(false);
    }
    if (item.out == null || outcome == null) {
      return () -> {};
    }
    recorded.accept(item.out, outcome);
    return () -> finished.accept(item.out);
  }

  private Outcome withdrawn(Item item, String detail) {
    return new Outcome.Failed("no answer within " + limit(item) + ": withdrawn; " + detail);
  }

  private void holdBack(Lane lane, Item item, boolean unknownName) {
    lane.waiting.put(item.seq, item);
    for (Item later : new ArrayList<>(lane.inFlight.tailMap(item.seq, false).values())) {
      lane.inFlight.remove(later.seq);
      later.inFlight = false;
      inFlightBytes -= later.bytes;
      lane.waiting.put(later.seq, later);
    }
    if (unknownName) {
      lane.unknownName = true;
    } else if (follows(lane, item)) {
      // busy because an earlier message of the lane waits (the other side holds the name at
      // it): that one's answer sets the lane's wait, one wait for the lane, not one for each
      return;
    } else {
      Duration hold = lane.busyWait;
      lane.heldFor = item.seq;
      lane.holdUntilNanos = System.nanoTime() + hold.toNanos();
      Duration doubled = hold.multipliedBy(2);
      lane.busyWait = doubled.compareTo(MOST_BUSY_WAIT) > 0 ? MOST_BUSY_WAIT : doubled;
      var _ = scheduler.schedule(this::wake, hold.toNanos(), TimeUnit.NANOSECONDS);
    }
  }

  /** Whether an earlier message of the lane is on its way or waits again: the lane's head. */
  private static boolean follows(Lane lane, Item item) {
    return !lane.inFlight.headMap(item.seq, false).isEmpty()
        || !lane.waiting.headMap(item.seq, false).isEmpty();
  }

  private synchronized void wake() {
    notifyAll();
  }

  private void deadline(UUID id) {
    Session withdrawOn = null;
    Runnable after = null;
    synchronized (this) {
      Item item = items.get(id);
      if (item == null) {
        return;
      }
      if (item.taken) {
        after = end(item, new Outcome.Failed(takenNoAnswer(item)));
      } else if (!item.inFlight) {
        after = end(item, new Outcome.Failed("no answer within " + limit(item) + ": not sent ("
            + (session == null ? (otherNameKnown ? otherName + " offline"
                : "the other side is offline") : "waiting its turn") + "), withdrawn"));
      } else {
        item.withdrawing = true;
        withdrawOn = session;
        item.timer = scheduler.schedule(() -> graceOver(id), WITHDRAW_GRACE.toNanos(),
            TimeUnit.NANOSECONDS);
      }
    }
    if (after != null) {
      after.run();
    }
    if (withdrawOn != null) {
      try {
        withdrawOn.send(new Frame.Withdraw(id));
      } catch (SessionClosed e) {
        // detach ends the withdrawal
      }
    }
  }

  private void graceOver(UUID id) {
    Runnable after = null;
    synchronized (this) {
      Item item = items.get(id);
      if (item != null && item.withdrawing) {
        after = end(item, withdrawn(item, "no word yet from " + otherName));
      }
    }
    if (after != null) {
      after.run();
    }
  }

  /** The words for a call taken but not answered in time; a server's Bridge In may be unwired. */
  private String takenNoAnswer(Item item) {
    return "taken by " + otherName + ", but no answer within " + limit(item)
        + (otherIsServer ? " (is Bridge In's reply connected?)" : "");
  }

  private static String limit(Item item) {
    Duration limit = item.out.timeLimit();
    return limit.toMillis() % 1000 == 0 ? limit.toSeconds() + " s" : limit.toMillis() + " ms";
  }

  private Lane lane(String name) {
    return lanes.computeIfAbsent(name, n -> new Lane(n, firstBusyWait));
  }

  // ---- the sending thread ----

  private void sendLoop() {
    while (true) {
      Item item;
      Session on;
      List<Runnable> after = new ArrayList<>();
      synchronized (this) {
        if (closed) {
          return;
        }
        sweepOld(after);
        item = after.isEmpty() ? next() : null;
        on = session;
        if (item == null && after.isEmpty()) {
          try {
            wait(200);
          } catch (InterruptedException e) {
            return;
          }
          continue;
        }
      }
      after.forEach(Runnable::run);
      if (item == null) {
        continue;
      }
      try {
        send(on, item);
      } catch (SessionClosed e) {
        // detach puts it back
      } catch (RuntimeException e) {
        // never let the sending thread die: end the connection in words; detach puts it back
        warnOnce("Sending failed: " + e.getMessage());
        on.close("this side failed sending: " + e.getMessage());
      }
    }
  }

  private Item next() {
    if (session == null || !session.isOpen() || offers == null) {
      return null;
    }
    List<Lane> all = new ArrayList<>(lanes.values());
    long now = System.nanoTime();
    for (int i = 0; i < all.size(); i++) {
      Lane lane = all.get((nextLane + i) % all.size());
      if (lane.waiting.isEmpty() || lane.holdUntilNanos - now > 0) {
        continue;
      }
      if (!lane.name.equals(ANSWERS) && (lane.unknownName || !offers.takes(lane.name))) {
        continue;
      }
      Item head = lane.waiting.firstEntry().getValue();
      if (!lane.inFlight.isEmpty() && lane.inFlight.lastKey() > head.seq) {
        continue;
      }
      if (inFlightBytes > 0 && inFlightBytes + head.bytes > window) {
        continue;
      }
      lane.waiting.remove(head.seq);
      lane.inFlight.put(head.seq, head);
      head.inFlight = true;
      inFlightBytes += head.bytes;
      nextLane = (nextLane + i + 1) % all.size();
      return head;
    }
    return null;
  }

  private void send(Session on, Item item) {
    Frame frame;
    if (item.out != null) {
      Outgoing out = item.out;
      frame = frame(out, clock);
      if (firstSent.get(out.id()) == null) {
        // only for giving up after 24 hours: a refused write (a full disk) keeps it in memory,
        // says so, and sending goes on
        String cannot = firstSent.tryPut(out.id(), "sent");
        if (cannot != null) {
          warnOnce("This side cannot record when it first sent a message (" + cannot + "):"
              + " sending goes on; after a restart the 24 hours count again from then.");
        }
      }
    } else {
      frame = item.answer;
    }
    on.send(frame);
    List<Attached> attachments = item.attachments();
    for (int index = 0; index < attachments.size(); index++) {
      ByteBuffer data = attachments.get(index).data();
      long offset = 0;
      while (data.hasRemaining()) {
        int n = Math.min(FrameCodec.MAX_CHUNK_DATA_BYTES, data.remaining());
        ByteBuffer slice = data.slice(data.position(), n);
        on.send(new Chunk(item.id, index, offset, slice));
        data.position(data.position() + n);
        offset += n;
      }
    }
  }

  /**
   * {@return a message as its frame on the wire, a call with the time it has left now}
   *
   * @param out the message
   * @param clock the time
   */
  static Frame.Msg frame(Outgoing out, Clock clock) {
    Long left = null;
    if (out.isCall()) {
      left = Math.max(0, Duration.between(clock.instant(), out.deadline()).toMillis());
    }
    return new Frame.Msg(out.id(), out.to(), out.isCall(), left, out.payload(), out.tags(),
        out.priority(), out.traceId(), out.history(),
        out.attachments().stream().map(Attached::info).toList());
  }

  private void warnOnce(String words) {
    if (!words.equals(lastWarning)) {
      lastWarning = words;
      warn.accept(words);
    }
  }

  /** Gives up messages first sent more than 24 hours ago, at most once a minute. */
  private void sweepOld(List<Runnable> after) {
    Instant now = clock.instant();
    if (Duration.between(lastSweep, now).compareTo(Duration.ofMinutes(1)) < 0) {
      return;
    }
    lastSweep = now;
    for (Item item : new ArrayList<>(items.values())) {
      if (item.out == null || item.isCall()) {
        continue;
      }
      IdBook.Entry first = firstSent.get(item.id);
      if (first != null && Duration.between(first.at(), now).compareTo(GIVE_UP_AFTER) > 0) {
        after.add(end(item, new Outcome.Failed("not acknowledged 24 hours after it was first"
            + " sent: given up; it may have been delivered")));
      }
    }
  }

  @Override
  public void close() {
    synchronized (this) {
      closed = true;
      for (Item item : items.values()) {
        if (item.timer != null) {
          item.timer.cancel(false);
        }
      }
      notifyAll();
    }
    try {
      sender.join(5_000);
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
    }
  }
}
