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
import com.modcron.bridge.protocol.session.SessionListener;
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
import tools.jackson.core.JacksonException;
import tools.jackson.core.JsonParser;
import tools.jackson.core.JsonToken;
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
  /** The working memory reserved for the JSON frame being read on a session, until it is read. */
  private final Map<Session, MemoryLease> reading = new ConcurrentHashMap<>();
  /** The working memory of a message's JSON, read, until it is in the flow or refused. */
  private final Map<UUID, MemoryLease> readLeases = new ConcurrentHashMap<>();

  /**
   * JSON frames this size or smaller are read without being counted first: one transport
   * message, as every frame but a large message or answer is (what it builds is counted once it is
   * in the flow).
   */
  static final int READ_UNCOUNTED_BYTES = FrameCodec.MAX_PART_BYTES;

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
      hold(msg.id(), msg.to(), msg.call(), msg.timeoutMs(), arrivalNanos);
    }

    void hold(UUID id, String to, boolean call, Long timeoutMs, long arrivalNanos) {
      long ms = timeoutMs == null ? 0 : timeoutMs;
      heldAt.put(to, new Hold(id, call && ms > 0,
          arrivalNanos + TimeUnit.MILLISECONDS.toNanos(ms)));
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
   * A JSON frame arrived and is about to be read: what its value needs is counted first, from its
   * bytes, and reserved in the server's working memory. Never room for it: refused as too large,
   * so the other side gives it up; no room now: busy, and the other side sends it again later.
   *
   * @param session the session it came on
   * @param json its bytes, exactly those it is read from (not kept)
   * @return null to read it, or why not
   */
  SessionListener.Refusal beforeRead(Session session, byte[] json) {
    if (json.length <= READ_UNCOUNTED_BYTES) {
      return null;
    }
    if (json.length > maxMessageBytes) {
      return new SessionListener.Refusal(Result.TOO_LARGE, tooLarge(json.length));
    }
    long needs = JsonTree.ofFrame(json) + json.length;
    try {
      MemoryLease lease = host.memory().reserve(needs);
      MemoryLease before = reading.put(session, lease);
      if (before != null) {
        before.close();
      }
      return null;
    } catch (Overloaded e) {
      if (Never.said(e)) {
        return new SessionListener.Refusal(Result.TOO_LARGE, Never.TOO_LARGE + "Its JSON would"
            + " need about " + Sizes.mb(needs) + " of working memory to read, more than this"
            + " server can ever give. Send less JSON in one message, or put large data in an"
            + " attachment");
      }
      holdUnread(session, json);
      return new SessionListener.Refusal(Result.BUSY, "No room now to read its JSON (about "
          + Sizes.mb(needs) + " of working memory): it is kept and sent again later");
    }
  }

  /**
   * A message refused busy before it was read holds its name, as one refused for room for its
   * attachments does: nothing later to that name is handed on before it comes again. Its name is
   * read from its bytes by a scan that builds nothing.
   */
  private void holdUnread(Session session, byte[] json) {
    Unread m = unread(json);
    if (m == null || !"msg".equals(m.type()) || m.to() == null || m.id() == null) {
      return;
    }
    Inflow inflow = inflows.computeIfAbsent(session, s -> new Inflow());
    synchronized (this) {
      if (inflow.heldAt(m.to()) == null) {
        inflow.hold(m.id(), m.to(), m.call(), m.timeoutMs(), System.nanoTime());
      }
    }
  }

  /** What a scan of a frame not read finds: its kind, id, name, and whether it is a call. */
  record Unread(String type, UUID id, String to, boolean call, Long timeoutMs) {}

  /**
   * {@return what a frame's top-level keys say, read by a scan that builds nothing, or null if it
   * is not a JSON object}: where a key comes twice, what the parse takes, the first {@code "t"}
   * (the kind decides what the frame is read as) and the last of the others
   *
   * @param json the frame's JSON
   */
  static Unread unread(byte[] json) {
    String type = null;
    String to = null;
    UUID id = null;
    boolean call = false;
    Long timeoutMs = null;
    try (JsonParser parser = FrameCodec.mapper().createParser(json)) {
      if (parser.nextToken() != JsonToken.START_OBJECT) {
        return null;
      }
      for (String name = parser.nextName(); name != null; name = parser.nextName()) {
        JsonToken value = parser.nextToken();
        switch (name) {
          case "t" -> {
            if (type == null && value == JsonToken.VALUE_STRING) {
              type = parser.getString();
            }
          }
          case "to" -> to = value == JsonToken.VALUE_STRING ? parser.getString() : null;
          case "id" -> id = value == JsonToken.VALUE_STRING ? uuid(parser.getString()) : null;
          case "call" -> call = value == JsonToken.VALUE_TRUE;
          case "timeoutMs" -> timeoutMs = value == JsonToken.VALUE_NUMBER_INT
              ? parser.getLongValue() : null;
          default -> {
            // read past below
          }
        }
        parser.skipChildren(); // a list or object in a key's place: past it, nothing built
      }
    } catch (JacksonException notRead) {
      return null; // the session ends on it as a frame that does not read
    }
    return new Unread(type, id, to, call, timeoutMs);
  }

  private static UUID uuid(String text) {
    try {
      return UUID.fromString(text);
    } catch (IllegalArgumentException e) {
      return null;
    }
  }

  /**
   * A message or answer was refused before it was read: as one too large, its attachment chunks
   * are dropped as they come, and the other side is told in words.
   *
   * @param session the session it came on
   * @param id its id
   * @param refusal why
   */
  void refused(Session session, UUID id, SessionListener.Refusal refusal) {
    Inflow inflow = inflows.computeIfAbsent(session, s -> new Inflow());
    inflow.skipping.add(id);
    send(session, new Ack(id, refusal.result(), refusal.words()));
  }

  /**
   * A JSON frame was read: the working memory reserved before it was read goes with its message
   * or answer until that is in the flow or refused; any other frame's is given back.
   *
   * @param session the session it came on
   * @param frame the frame
   */
  void read(Session session, Frame frame) {
    MemoryLease lease = reading.remove(session);
    if (lease == null) {
      return;
    }
    UUID id = switch (frame) {
      case Frame.Msg msg -> msg.id();
      case Frame.Answer answer -> answer.id();
      default -> null;
    };
    MemoryLease before = id == null ? lease : readLeases.put(id, lease);
    if (before != null) {
      before.close();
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
        // the chunks of its later attachments are still coming: dropped, not out of order
        inflow.skipping.add(chunk.messageId());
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
    MemoryLease unread = reading.remove(session);
    if (unread != null) {
      unread.close();
    }
    synchronized (this) {
      for (Worker worker : byName.values()) {
        dropQueued(worker, w -> w.session() == session);
      }
    }
  }

  /** {@return the working memory a message's JSON was counted to need before it was read, or 0} */
  private long counted(UUID id) {
    MemoryLease json = readLeases.get(id);
    return json == null ? 0 : json.bytes();
  }

  /** Gives back the working memory held for a message's JSON and attachments, if any. */
  private void release(UUID id) {
    MemoryLease lease = leases.remove(id);
    if (lease != null) {
      lease.close();
    }
    MemoryLease json = readLeases.remove(id);
    if (json != null) {
      json.close();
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
    long attachmentBytes = 0;
    for (AttachmentInfo info : infos) {
      attachmentBytes += info.size();
    }
    long size = FrameCodec.encode(frame).jsonBytes() + attachmentBytes;
    if (size > maxMessageBytes) {
      inflow.skipping.add(id);
      release(id);
      send(session, new Ack(id, Result.TOO_LARGE, tooLarge(size)));
      return;
    }
    if (attachmentBytes > 0) {
      try {
        leases.put(id, host.memory().reserve(attachmentBytes));
      } catch (Overloaded e) {
        inflow.skipping.add(id);
        if (Never.said(e)) {
          // the server can never give it: the other side gives it up, never sends it again
          release(id);
          host.log().info("Never room for the attachments of message " + id + ": "
              + e.getMessage());
          send(session, new Ack(id, Result.TOO_LARGE,
              NotTaken.neverRoomForAttachments(attachmentBytes, infos.size())));
          return;
        }
        if (frame instanceof Frame.Msg msg) {
          synchronized (this) {
            if (inflow.heldAt(msg.to()) == null) {
              inflow.hold(msg, arrival);
            }
          }
        }
        release(id);
        host.log().info("No room now for the attachments of message " + id + ": "
            + e.getMessage());
        send(session, new Ack(id, Result.BUSY, NotTaken.noRoomForAttachments(attachmentBytes)));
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

  private String tooLarge(long size) {
    return "too large: " + Sizes.mb(size) + "; this side takes at most " + Sizes.mb(maxMessageBytes)
        + (maxMessageSet
            ? ", its pairing's largest message."
            : ", what all the inboxes of its server can hold together, as its pairing's largest"
                + " message is empty. To take it, set the largest message in that pairing.");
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
    // sent outside this intake's lock: a send may end the connection, and its close takes the
    // lock (a lock held over a send waits on the close, and the close on the lock)
    boolean dropped = false;
    synchronized (this) {
      for (Worker worker : byName.values()) {
        if (dropQueued(worker, w -> w.session() == session && w.msg().id().equals(id))) {
          dropped = true;
          break;
        }
      }
      // held for want of room or after a refusal, and given up: the name is free again
      dropped = dropped || inflow.release(id);
    }
    if (dropped) {
      send(session, new Ack(id, Result.EXPIRED, "withdrawn by the caller"));
      return;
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
        msg.traceId(), msg.history(), work.files(), leases.get(msg.id()), counted(msg.id()));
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
