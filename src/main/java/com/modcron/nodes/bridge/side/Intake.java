// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.bridge.side;

import com.modcron.bridge.protocol.Chunk;
import com.modcron.bridge.protocol.Frame;
import com.modcron.bridge.protocol.Frame.Ack;
import com.modcron.bridge.protocol.Frame.AttachmentInfo;
import com.modcron.bridge.protocol.Frame.Result;
import com.modcron.bridge.protocol.FrameCodec;
import com.modcron.bridge.protocol.ProtocolViolation;
import com.modcron.bridge.protocol.session.Session;
import com.modcron.bridge.protocol.session.SessionClosed;
import com.modcron.node.MemoryLease;
import com.modcron.node.Overloaded;
import java.nio.ByteBuffer;
import java.time.Duration;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.TimeUnit;
import tools.jackson.databind.JsonNode;

/**
 * The receiving half of a pairing: a message to one of this side's names is handed to its Bridge
 * In, one at a time per name and in order, and acknowledged once it is in the flow. The ids taken
 * are kept 24 hours, so a message that comes again is acknowledged without being handed on again.
 * Answers to this side's calls go to {@link Sending}.
 */
final class Intake {
  private final SideHost host;
  private final IdBook seen;
  private final Sending sending;
  private final Counts counts;
  private final ExecutorService workers;
  private final java.time.Clock clock;
  private final long maxMessageBytes;
  private final boolean maxMessageSet;
  private final Map<String, Worker> byName = new HashMap<>();
  private final Map<Session, Inflow> inflows = new ConcurrentHashMap<>();
  private final Map<UUID, MemoryLease> leases = new ConcurrentHashMap<>();

  /** What arrives on one session: attachments being received, names held, calls withdrawn. */
  private static final class Inflow {
    final Map<UUID, Assembly> assemblies = new HashMap<>();
    final Set<UUID> skipping = ConcurrentHashMap.newKeySet();
    final Map<String, Hold> heldAt = new ConcurrentHashMap<>();
    final Set<UUID> withdrawn = ConcurrentHashMap.newKeySet();

    /**
     * {@return the message a name is held at, or null}: a call's hold ends when its time runs out,
     * as the other side then gives it up and never sends it again; a send's lasts until it comes
     * again (the other side keeps it)
     *
     * @param name the name
     */
    UUID heldAt(String name) {
      Hold hold = heldAt.get(name);
      if (hold == null) {
        return null;
      }
      if (hold.ends() && hold.untilNanos() - System.nanoTime() <= 0) {
        heldAt.remove(name, hold);
        return null;
      }
      return hold.id();
    }

    /** Holds a name at a message: nothing later to that name is handed on before it. */
    void hold(Frame.Msg msg, long arrivalNanos) {
      long timeoutMs = msg.timeoutMs() == null ? 0 : msg.timeoutMs();
      heldAt.put(msg.to(), new Hold(msg.id(), msg.call() && timeoutMs > 0,
          arrivalNanos + TimeUnit.MILLISECONDS.toNanos(timeoutMs)));
    }

    /** Ends a name's hold at this message, if it is held there (it was withdrawn). */
    boolean release(UUID id) {
      return heldAt.values().removeIf(h -> h.id().equals(id));
    }
  }

  /** A name held at a message, for a call until its time runs out. */
  private record Hold(UUID id, boolean ends, long untilNanos) {}

  private static final class Assembly {
    final Frame frame;
    final List<AttachmentInfo> infos;
    final long arrivalNanos;
    final List<Attached> done = new ArrayList<>();
    ByteBuffer current;
    byte[] currentArray;

    Assembly(Frame frame, List<AttachmentInfo> infos, long arrivalNanos) {
      this.frame = frame;
      this.infos = infos;
      this.arrivalNanos = arrivalNanos;
    }
  }

  private record Work(Session session, Frame.Msg msg, long arrivalNanos, List<Attached> files) {}

  private final class Worker implements Runnable {
    final ArrayDeque<Work> queue = new ArrayDeque<>();
    boolean running;

    @Override
    public void run() {
      while (true) {
        Work work;
        synchronized (Intake.this) {
          work = queue.poll();
          if (work == null) {
            running = false;
            return;
          }
        }
        try {
          handle(work);
        } catch (RuntimeException e) {
          host.log().error("Handing on message " + work.msg().id() + " failed", e);
          work.session().close("this side failed handing a message on: " + e.getMessage());
        }
      }
    }
  }

  Intake(SideHost host, IdBook seen, Sending sending, Counts counts, ExecutorService workers,
      long maxMessageBytes, boolean maxMessageSet, java.time.Clock clock) {
    this.host = host;
    this.seen = seen;
    this.sending = sending;
    this.counts = counts;
    this.workers = workers;
    this.maxMessageBytes = maxMessageBytes;
    this.maxMessageSet = maxMessageSet;
    this.clock = clock;
  }

  /**
   * A {@code msg}, {@code answer} or {@code withdraw} arrived.
   *
   * @param session the session it came on
   * @param frame the frame
   */
  void frame(Session session, Frame frame) {
    Inflow inflow = inflows.computeIfAbsent(session, s -> new Inflow());
    switch (frame) {
      case Frame.Msg msg -> arrived(session, inflow, msg, msg.attachments(), msg.id());
      case Frame.Answer answer -> arrived(session, inflow, answer, answer.attachments(), answer.id());
      case Frame.Withdraw withdraw -> withdraw(session, inflow, withdraw.id());
      default -> throw new IllegalArgumentException("not the intake's frame: " + frame);
    }
  }

  /**
   * An attachment chunk arrived.
   *
   * @param session the session it came on
   * @param chunk the chunk
   */
  void chunk(Session session, Chunk chunk) {
    Inflow inflow = inflows.computeIfAbsent(session, s -> new Inflow());
    if (inflow.skipping.contains(chunk.messageId())) {
      return;
    }
    Assembly assembly = inflow.assemblies.get(chunk.messageId());
    if (assembly == null || chunk.attachment() != assembly.done.size()
        || chunk.offset() != (assembly.current == null ? 0 : assembly.current.position())) {
      throw new ProtocolViolation("a chunk out of order for " + chunk.messageId());
    }
    AttachmentInfo info = assembly.infos.get(assembly.done.size());
    if (assembly.current == null) {
      // the array is handed to the flow as it is, counted in the lease reserved for it
      assembly.currentArray = new byte[Math.toIntExact(info.size())];
      assembly.current = ByteBuffer.wrap(assembly.currentArray);
    }
    ByteBuffer data = chunk.data();
    if (data.remaining() > assembly.current.remaining()) {
      throw new ProtocolViolation("an attachment longer than its size");
    }
    assembly.current.put(data);
    if (!assembly.current.hasRemaining()) {
      ByteBuffer whole = assembly.current.flip();
      byte[] received = assembly.currentArray;
      assembly.current = null;
      assembly.currentArray = null;
      if (!Attached.sha256(whole.duplicate()).equals(info.sha256())) {
        inflow.assemblies.remove(chunk.messageId());
        release(chunk.messageId());
        send(session, new Ack(chunk.messageId(), Result.REFUSED,
            "the attachment " + info.name() + " does not match its sha256"));
        return;
      }
      assembly.done.add(Attached.received(info.name(), info.contentType(), received));
      skipEmpty(assembly);
      if (assembly.done.size() == assembly.infos.size()) {
        inflow.assemblies.remove(chunk.messageId());
        complete(session, inflow, assembly.frame, assembly.arrivalNanos, assembly.done);
      }
    }
  }

  /**
   * A session closed: what it brought and was not handed on yet is dropped, untaken.
   *
   * @param session the session
   */
  void closed(Session session) {
    Inflow inflow = inflows.remove(session);
    if (inflow != null) {
      inflow.assemblies.keySet().forEach(this::release);
    }
    synchronized (this) {
      for (Worker worker : byName.values()) {
        dropQueued(worker, w -> w.session() == session);
      }
    }
  }

  /** Gives back the working memory held for a message's attachments, if any. */
  private void release(UUID id) {
    MemoryLease lease = leases.remove(id);
    if (lease != null) {
      lease.close();
    }
  }

  private boolean dropQueued(Worker worker, java.util.function.Predicate<Work> which) {
    boolean any = false;
    for (var it = worker.queue.iterator(); it.hasNext(); ) {
      Work w = it.next();
      if (which.test(w)) {
        it.remove();
        release(w.msg().id());
        any = true;
      }
    }
    return any;
  }

  private void arrived(Session session, Inflow inflow, Frame frame, List<AttachmentInfo> infos,
      UUID id) {
    // sent again: its chunks are this time's (the chunks of one message come together)
    inflow.skipping.remove(id);
    long arrival = System.nanoTime();
    long size = FrameCodec.encode(frame).jsonBytes();
    for (AttachmentInfo info : infos) {
      size += info.size();
    }
    if (size > maxMessageBytes) {
      inflow.skipping.add(id);
      send(session, new Ack(id, Result.TOO_LARGE, "too large: " + Sizes.mb(size)
          + "; this side takes at most " + Sizes.mb(maxMessageBytes) + (maxMessageSet
              ? ", its pairing's largest message."
              : ", what all the inboxes of its server can hold together, as its pairing's"
                  + " largest message is empty. To take it, set the largest message in that"
                  + " pairing.")));
      return;
    }
    long attachmentBytes = size - FrameCodec.encode(frame).jsonBytes();
    if (attachmentBytes > 0) {
      try {
        leases.put(id, host.memory().reserve(attachmentBytes));
      } catch (Overloaded e) {
        inflow.skipping.add(id);
        if (frame instanceof Frame.Msg msg) {
          synchronized (this) {
            if (inflow.heldAt(msg.to()) == null) {
              inflow.hold(msg, arrival);
            }
          }
        }
        send(session, new Ack(id, Result.BUSY, "no room for its attachments now: "
            + e.getMessage()));
        return;
      }
    }
    Assembly assembly = new Assembly(frame, infos, arrival);
    skipEmpty(assembly);
    if (assembly.done.size() == infos.size()) {
      complete(session, inflow, frame, arrival, assembly.done);
    } else {
      inflow.assemblies.put(id, assembly);
    }
  }

  private static void skipEmpty(Assembly assembly) {
    while (assembly.done.size() < assembly.infos.size()
        && assembly.infos.get(assembly.done.size()).size() == 0) {
      AttachmentInfo info = assembly.infos.get(assembly.done.size());
      assembly.done.add(Attached.received(info.name(), info.contentType(), new byte[0]));
    }
  }

  private void complete(Session session, Inflow inflow, Frame frame, long arrival,
      List<Attached> files) {
    if (frame instanceof Frame.Answer answer) {
      sending.answer(answer, files);
      // the node that takes the answer counts it from then on
      release(answer.id());
      send(session, new Ack(answer.id(), Result.TAKEN, null));
      return;
    }
    Frame.Msg msg = (Frame.Msg) frame;
    IdBook.Entry before = seen.get(msg.id());
    if (before != null && !HANDING.equals(before.word())) {
      release(msg.id());
      repeat(session, msg.id(), before);
      return;
    }
    boolean takes = taker(msg.to()).isPresent();
    Ack refusal = null;
    synchronized (this) {
      // The name's hold is read and the message queued under the lock a worker holds the name
      // and drops what is queued after a refused message under: a later message is queued before
      // the refusal (and dropped, busy) or sees the hold (busy), never handed on ahead of it.
      UUID heldAt = inflow.heldAt(msg.to());
      if (heldAt != null && !heldAt.equals(msg.id())) {
        refusal = new Ack(msg.id(), Result.BUSY, "held: an earlier message to '" + msg.to()
            + "' waits");
      } else if (!takes) {
        inflow.hold(msg, arrival);
        refusal = new Ack(msg.id(), Result.UNKNOWN_NAME, "nothing here takes '" + msg.to() + "'");
      } else {
        inflow.heldAt.remove(msg.to());
        Worker worker = byName.computeIfAbsent(msg.to(), n -> new Worker());
        worker.queue.add(new Work(session, msg, arrival, files));
        if (!worker.running) {
          worker.running = true;
          workers.execute(worker);
        }
      }
    }
    if (refusal != null) {
      release(msg.id());
      send(session, refusal);
    }
  }

  private Optional<Taker> taker(String name) {
    return host.takers().stream().filter(t -> t.name().equals(name)).findFirst();
  }

  private void withdraw(Session session, Inflow inflow, UUID id) {
    IdBook.Entry before = seen.get(id);
    if (before != null && !HANDING.equals(before.word())) {
      send(session, new Ack(id, Result.TAKEN, null));
      return;
    }
    synchronized (this) {
      for (Worker worker : byName.values()) {
        if (dropQueued(worker, w -> w.session() == session && w.msg().id().equals(id))) {
          send(session, new Ack(id, Result.EXPIRED, "withdrawn by the caller"));
          return;
        }
      }
    }
    synchronized (this) {
      // held for want of room or after a refusal, and given up: the name is free again
      if (inflow.release(id)) {
        send(session, new Ack(id, Result.EXPIRED, "withdrawn by the caller"));
        return;
      }
    }
    // not complete yet, or being handed on right now: its acknowledgement follows
    inflow.withdrawn.add(id);
  }

  private void handle(Work work) {
    try {
      handOn(work);
    } finally {
      // in the flow now, the message is counted by the engine
      release(work.msg().id());
    }
  }

  private void handOn(Work work) {
    Session session = work.session();
    Frame.Msg msg = work.msg();
    if (session.isClosed()) {
      return;
    }
    IdBook.Entry before = seen.get(msg.id());
    boolean maybeTwice = before != null && HANDING.equals(before.word());
    if (before != null && !maybeTwice) {
      repeat(session, msg.id(), before);
      return;
    }
    Inflow inflow = inflows.get(session);
    Duration left = null;
    if (msg.call()) {
      if (inflow != null && inflow.withdrawn.remove(msg.id())) {
        send(session, new Ack(msg.id(), Result.EXPIRED, "withdrawn by the caller"));
        return;
      }
      long timeoutMs = msg.timeoutMs() == null ? 0 : msg.timeoutMs();
      left = Duration.ofMillis(timeoutMs).minusNanos(System.nanoTime() - work.arrivalNanos());
      if (left.isNegative() || left.isZero()) {
        send(session, new Ack(msg.id(), Result.EXPIRED,
            "its time ran out before its turn came"));
        return;
      }
    }
    Optional<Taker> taker = taker(msg.to());
    if (taker.isEmpty()) {
      hold(session, msg, work.arrivalNanos(), Result.UNKNOWN_NAME,
          "nothing here takes '" + msg.to() + "'");
      return;
    }
    if (!taker.get().enabled()) {
      hold(session, msg, work.arrivalNanos(), Result.BUSY,
          "'" + msg.to() + "' is switched off here for now");
      return;
    }
    Map<String, String> tags = msg.tags();
    if (maybeTwice) {
      // The server stopped between recording the id as being handed on and keeping it as taken:
      // the flow may or may not have it, and the engine cannot be asked by this id. A loss is
      // worse than a repeat: hand it on again, marked with its id, and say so.
      tags = new java.util.LinkedHashMap<>(tags);
      tags.put(MAYBE_TWICE, msg.id().toString());
      host.log().warn("Message " + msg.id() + " to '" + msg.to() + "' was being handed on when"
          + " this server stopped: handed on again, tagged " + MAYBE_TWICE + "=" + msg.id()
          + ", as the flow may not have it.");
    }
    JsonNode payload = msg.payload();
    Taker chosen = taker.get();
    if (chosen.details() != ArrivalDetails.NONE) {
      var other = session.otherHello();
      payload = chosen.details().apply(payload, msg.to(), host.pairingName(),
          other.kind().wire(), other.name(), msg.call(), msg.id(), clock.instant());
    }
    Arrival arrival = new Arrival(msg.id(), msg.to(), payload, tags, msg.priority(),
        msg.traceId(), msg.history(), work.files(), leases.get(msg.id()));
    // The id is on disk as being handed on BEFORE the engine gets the message. When it cannot be
    // recorded (a full disk), nothing is handed on: busy, in words, and the other side sends it
    // again later.
    String cannot = seen.tryPut(msg.id(), HANDING);
    if (cannot != null) {
      seen.forget(msg.id());
      warnOnce("This side cannot record the messages it takes (" + cannot + "): it takes none"
          + " until it can; the other side keeps them and sends them again.");
      hold(session, msg, work.arrivalNanos(), Result.BUSY,
          "the other side cannot record what it takes now: " + cannot);
      return;
    }
    try {
      host.hand(chosen, arrival, left, msg.call() ? answering(msg.id()) : null);
    } catch (NotTaken e) {
      if (e.result() == Result.BUSY) {
        notTaken(msg.id());
        hold(session, msg, work.arrivalNanos(), Result.BUSY, e.getMessage());
      } else {
        // refused, or too large for this server ever: given up at the other side
        keep(msg.id(), "refused " + e.getMessage());
        send(session, new Ack(msg.id(), e.result(), e.getMessage()));
      }
      return;
    } catch (RuntimeException e) {
      notTaken(msg.id()); // not in the flow: it may come again
      throw e;
    }
    // in the flow now: kept as taken in memory even if the disk refuses the line (then a restart
    // finds "handing" and hands it on again, marked: at most one repeat, with its id)
    keep(msg.id(), "taken");
    counts.taken.incrementAndGet();
    send(session, new Ack(msg.id(), Result.TAKEN, null));
  }

  /** The word kept while a message is being handed to the engine. */
  static final String HANDING = "handing";

  /** The tag on a message handed on again after a stop in the middle of handing it on. */
  public static final String MAYBE_TWICE = "bridge-maybe-twice";

  private void notTaken(UUID id) {
    seen.forget(id);
    String cannot = seen.tryPut(id, "not taken");
    seen.forget(id);
    if (cannot != null) {
      warnOnce("This side cannot record the messages it takes (" + cannot + ").");
    }
  }

  private void keep(UUID id, String word) {
    String cannot = seen.tryPut(id, word);
    if (cannot != null) {
      warnOnce("This side cannot record the messages it takes (" + cannot + "): what it took"
          + " is known until it restarts.");
    }
  }

  private volatile String lastWarning;

  private void warnOnce(String words) {
    if (!words.equals(lastWarning)) {
      lastWarning = words;
      host.log().warn(words);
    }
  }

  /** Answers busy (or unknown-name) and holds the name until this message comes again. */
  private void hold(Session session, Frame.Msg msg, long arrivalNanos, Result result,
      String words) {
    Inflow inflow = inflows.get(session);
    List<UUID> later = new ArrayList<>();
    synchronized (this) {
      // held and dropped under one lock with complete's queueing: nothing later slips past
      if (inflow != null) {
        inflow.hold(msg, arrivalNanos);
      }
      Worker worker = byName.get(msg.to());
      if (worker != null) {
        for (Work w : worker.queue) {
          if (w.session() == session) {
            later.add(w.msg().id());
          }
        }
        dropQueued(worker, w -> w.session() == session);
      }
    }
    for (UUID id : later) {
      send(session, new Ack(id, Result.BUSY, "held: an earlier message to '" + msg.to()
          + "' waits"));
    }
    send(session, new Ack(msg.id(), result, words));
  }

  private Answering answering(UUID callId) {
    return new Answering() {
      private boolean done;

      @Override
      public void answer(JsonNode payload, Map<String, String> tags, List<Attached> attachments) {
        if (once()) {
          Frame.Answer answer = new Frame.Answer(UUID.randomUUID(), callId, payload, tags,
              attachments.stream().map(Attached::info).toList(), null);
          try {
            FrameCodec.requireJsonWithinLimit(answer, "the answer");
          } catch (IllegalArgumentException e) {
            sending.submitAnswer(new Frame.Answer(UUID.randomUUID(), callId, null, null, null,
                "too large: " + e.getMessage()), List.of());
            return;
          }
          sending.submitAnswer(answer, attachments);
        }
      }

      @Override
      public void error(String words) {
        if (once()) {
          sending.submitAnswer(new Frame.Answer(UUID.randomUUID(), callId, null, null, null,
              words), List.of());
        }
      }

      private synchronized boolean once() {
        boolean first = !done;
        done = true;
        return first;
      }
    };
  }

  private void repeat(Session session, UUID id, IdBook.Entry before) {
    counts.repeats.incrementAndGet();
    if (before.word().startsWith("refused ")) {
      send(session, new Ack(id, Result.REFUSED, before.word().substring("refused ".length())));
    } else {
      send(session, new Ack(id, Result.REPEAT, null));
    }
  }

  private void send(Session session, Ack ack) {
    try {
      session.send(ack);
    } catch (SessionClosed e) {
      // the other side sends it again on its next connection
    }
  }
}
