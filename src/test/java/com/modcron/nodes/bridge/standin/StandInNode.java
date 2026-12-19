// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.bridge.standin;

import com.modcron.node.Attachment;
import com.modcron.node.Context;
import com.modcron.node.HttpReply;
import com.modcron.node.Logger;
import com.modcron.node.Message;
import com.modcron.node.NodeControl;
import com.modcron.node.NodeError;
import com.modcron.node.NodeHost;
import com.modcron.node.NodeInfo;
import com.modcron.node.OutputInfo;
import com.modcron.node.Outputs;
import com.modcron.node.ProcessNode;
import com.modcron.node.WaitingMessage;
import java.io.BufferedWriter;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Base64;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.function.Consumer;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;
import tools.jackson.databind.node.JsonNodeFactory;
import tools.jackson.databind.node.ObjectNode;

/**
 * A processing node as the stand-in engine runs it (one worker): its inbox, kept on disk across a
 * restart, with messages handed back ("not yet") and offered again by {@link #offerAgain}, the
 * shape Node API 0.10 agreed for {@code Member.offerAgain()}: the node gets {@code onMessage}
 * with the first handed-back message, and reaches the rest with {@code inbox()} and {@code take}.
 * A new instance (a restart) is offered every message.
 *
 * @param <C> the node's config record
 */
public final class StandInNode<C extends Record> implements AutoCloseable {
  private static final JsonMapper JSON = JsonMapper.builder().build();

  /** What came out of an output, or the error output (its words in {@code what}). */
  public record Out(Message message, String what) {}

  private final StandInServer server;
  private final String id;
  private final String typeId;
  private final ProcessNode<C> node;
  private final C config;
  private final Path inboxFile;
  private final TreeMap<Long, Entry> inbox = new TreeMap<>();
  private final Map<String, Long> seqById = new HashMap<>();
  private final java.util.TreeSet<Long> offered = new java.util.TreeSet<>();
  private final List<Out> out = new CopyOnWriteArrayList<>();
  private final List<Out> errors = new CopyOnWriteArrayList<>();
  private final Host host = new Host();
  private volatile Consumer<Message> wired;
  private BufferedWriter log;
  private Thread worker;
  private boolean nudged;
  private boolean stopping;
  private long nextSeq;
  private volatile String alarm;
  private volatile com.modcron.node.NodeMemory memory = com.modcron.node.NodeMemory.UNCOUNTED;

  private static final class Entry {
    final StandInMessage message;
    boolean notYet;

    Entry(StandInMessage message) {
      this.message = message;
    }
  }

  StandInNode(StandInServer server, String id, String typeId, ProcessNode<C> node, C config,
      Path inboxFile) {
    this.server = server;
    this.id = id;
    this.typeId = typeId;
    this.node = node;
    this.config = config;
    this.inboxFile = inboxFile;
  }

  /** {@return the node's id} */
  public String id() {
    return id;
  }

  /** {@return the node itself, started on this stand-in's host: to call its actions} */
  public ProcessNode<C> instance() {
    return node;
  }

  /** {@return its config} */
  public C config() {
    return config;
  }

  /**
   * Leads the node's {@code out} output somewhere (another node's inbox, say).
   *
   * @param target what takes each message
   */
  public void wire(Consumer<Message> target) {
    wired = target;
  }

  /** {@return the messages that came out of {@code out}} */
  public List<Out> out() {
    return out;
  }

  /** {@return the messages that left by the error output} */
  public List<Out> errors() {
    return errors;
  }

  /**
   * The node's own working memory, for a test: uncounted unless set.
   *
   * @param newMemory the memory
   */
  public void memory(com.modcron.node.NodeMemory newMemory) {
    memory = newMemory;
  }

  /** {@return the node's alarm, or null} */
  public String alarm() {
    return alarm;
  }

  /** {@return how many messages wait in its inbox} */
  public synchronized int inboxSize() {
    return inbox.size();
  }

  /**
   * A new message into the inbox, as if from a node before it.
   *
   * @param payload its payload
   * @return the message as it waits
   */
  public Message send(JsonNode payload) {
    return deliver(message(payload));
  }

  /**
   * {@return a new message, not yet delivered}
   *
   * @param payload its payload
   */
  public Message message(JsonNode payload) {
    return new StandInMessage(server.newId("m"), null, server.newId("t"), payload, Set.of(), 5,
        Map.of(), null, List.of(), null, 0);
  }

  /**
   * A message into the inbox, as the engine delivers one.
   *
   * @param message the message
   * @return the message as it waits
   */
  public Message deliver(Message message) {
    StandInMessage arriving;
    synchronized (this) {
      long seq = nextSeq++;
      StandInMessage m = message instanceof StandInMessage s ? s : copy(message);
      arriving = new StandInMessage(server.newId("m"), m.id(), m.traceId(), m.payload(), m.tags(),
          m.priority(), m.attachments(), m.error(), m.history(), server.now(), seq);
      put(arriving);
      persistAdd(arriving);
      notifyAll();
    }
    return arriving;
  }

  private static StandInMessage copy(Message m) {
    return new StandInMessage(m.id(), m.parentId(), m.traceId(), m.payload(), m.tags(),
        m.priority(), m.attachments(), m.error(), m.history(), null, 0);
  }

  private void put(StandInMessage m) {
    inbox.put(m.arrivalSeq(), new Entry(m));
    seqById.put(m.id(), m.arrivalSeq());
    offered.add(m.arrivalSeq());
  }

  /** Has its handed-back messages offered again: the first comes to {@code onMessage}. */
  public synchronized void offerAgain() {
    nudged = true;
    notifyAll();
  }

  // ---- running ----

  void start() throws Exception {
    load();
    node.start(host);
    stopping = false;
    worker = Thread.ofVirtual().name("node-" + id).start(this::work);
  }

  private void work() {
    while (true) {
      StandInMessage next;
      synchronized (this) {
        next = null;
        while (!stopping) {
          if (!offered.isEmpty()) {
            next = inbox.get(offered.first()).message;
          } else if (nudged) {
            nudged = false;
            if (!inbox.isEmpty()) {
              next = inbox.firstEntry().getValue().message;
            }
          }
          if (next != null) {
            break;
          }
          try {
            wait(100);
          } catch (InterruptedException e) {
            return;
          }
        }
        if (stopping) {
          return;
        }
        host.inHand.clear();
        host.inHand.add(next.id());
        host.handling = true;
      }
      Outputs result;
      try {
        result = node.onMessage(next, host);
      } catch (NodeError e) {
        result = Outputs.error(next, e.getMessage());
      } catch (Exception e) {
        result = Outputs.error(next, "crashed: " + e);
      }
      apply(result);
    }
  }

  private void apply(Outputs result) {
    Set<String> handedBack = new HashSet<>();
    List<Runnable> after = new ArrayList<>();
    synchronized (this) {
      host.handling = false;
      if (result.isError()) {
        errors.add(new Out(result.errorMessage(), result.errorWhat()));
      } else {
        for (Outputs.Emission e : result.emissions()) {
          out.add(new Out(e.message(), null));
          Consumer<Message> target = wired;
          if (target != null) {
            after.add(() -> target.accept(e.message()));
          }
        }
        for (Outputs.Failure f : result.failures()) {
          errors.add(new Out(f.message(), f.what()));
        }
        for (Outputs.NotYet n : result.notYet()) {
          handedBack.add(n.message().id());
        }
      }
      for (String inHand : host.inHand) {
        Long seq = seqById.get(inHand);
        if (seq == null) {
          continue;
        }
        if (handedBack.contains(inHand)) {
          inbox.get(seq).notYet = true;
          offered.remove(seq);
        } else {
          inbox.remove(seq);
          offered.remove(seq);
          seqById.remove(inHand);
          persistRemove(inHand);
        }
      }
      host.inHand.clear();
    }
    after.forEach(Runnable::run);
  }

  /** Stops the worker; the inbox stays on disk. */
  @Override
  public void close() {
    Thread running;
    synchronized (this) {
      stopping = true;
      notifyAll();
      running = worker;
    }
    if (running != null) {
      try {
        running.join(10_000);
      } catch (InterruptedException e) {
        Thread.currentThread().interrupt();
      }
    }
    node.stop(host);
    synchronized (this) {
      try {
        if (log != null) {
          log.close();
          log = null;
        }
      } catch (IOException e) {
        throw new UncheckedIOException(e);
      }
    }
  }

  // ---- the inbox on disk: one line per message added, one per message removed ----

  private synchronized void load() throws IOException {
    inbox.clear();
    seqById.clear();
    offered.clear();
    Files.createDirectories(inboxFile.getParent());
    if (Files.exists(inboxFile)) {
      Map<String, StandInMessage> kept = new LinkedHashMap<>();
      for (String line : Files.readAllLines(inboxFile, StandardCharsets.UTF_8)) {
        if (line.startsWith("A ")) {
          StandInMessage m;
          try {
            m = read(JSON.readTree(line.substring(2)));
          } catch (RuntimeException e) {
            continue; // a torn last line
          }
          kept.put(m.id(), m);
        } else if (line.startsWith("R ")) {
          kept.remove(line.substring(2));
        }
      }
      for (StandInMessage m : kept.values()) {
        put(m);
        nextSeq = Math.max(nextSeq, m.arrivalSeq() + 1);
      }
      Path compacted = inboxFile.resolveSibling(inboxFile.getFileName() + ".new");
      StringBuilder text = new StringBuilder();
      for (StandInMessage m : kept.values()) {
        text.append("A ").append(write(m)).append('\n');
      }
      Files.writeString(compacted, text);
      Files.move(compacted, inboxFile, java.nio.file.StandardCopyOption.REPLACE_EXISTING);
    }
    log = Files.newBufferedWriter(inboxFile, StandardCharsets.UTF_8, StandardOpenOption.CREATE,
        StandardOpenOption.APPEND);
  }

  private void persistAdd(StandInMessage m) {
    line("A " + write(m));
  }

  private void persistRemove(String messageId) {
    line("R " + messageId);
  }

  private void line(String text) {
    try {
      if (log != null) {
        log.write(text);
        log.write('\n');
        log.flush();
      }
    } catch (IOException e) {
      throw new UncheckedIOException(e);
    }
  }

  private static String write(StandInMessage m) {
    ObjectNode o = JSON.createObjectNode();
    o.put("id", m.id());
    o.put("traceId", m.traceId());
    o.set("payload", m.payload());
    o.putArray("tags").addAll(m.tags().stream().map(JsonNodeFactory.instance::stringNode)
        .toList());
    o.put("priority", m.priority());
    o.put("arrivedAt", m.arrivedAt().toString());
    o.put("seq", m.arrivalSeq());
    ObjectNode attachments = o.putObject("attachments");
    for (Attachment a : m.attachments().values()) {
      attachments.putObject(a.name()).put("type", a.contentType())
          .put("data", Base64.getEncoder().encodeToString(a.copyBytes()));
    }
    return o.toString();
  }

  private static StandInMessage read(JsonNode o) {
    Set<String> tags = new HashSet<>();
    o.get("tags").forEach(t -> tags.add(t.asString()));
    Map<String, Attachment> attachments = new LinkedHashMap<>();
    for (Map.Entry<String, JsonNode> e : o.get("attachments").properties()) {
      attachments.put(e.getKey(), new BytesAttachment(e.getKey(), e.getValue().get("type")
          .asString(), Base64.getDecoder().decode(e.getValue().get("data").asString())));
    }
    return new StandInMessage(o.get("id").asString(), null, o.get("traceId").asString(),
        o.get("payload"), tags, o.get("priority").asInt(), attachments, null, List.of(),
        Instant.parse(o.get("arrivedAt").asString()), o.get("seq").asLong());
  }

  // ---- the node's host ----

  /** The host a stand-in node is given; it knows its server, for {@code Pairings}. */
  final class Host implements NodeHost<C>, StandInServer.OnServer {
    final Set<String> inHand = new HashSet<>();
    boolean handling;

    @Override
    public StandInServer server() {
      return server;
    }

    @Override
    public com.modcron.node.NodeMemory memory() {
      return memory;
    }

    @Override
    public C config() {
      return config;
    }

    @Override
    public NodeInfo node() {
      return new NodeInfo(id, id, typeId, "flow", "flow", "ns", "ns");
    }

    @Override
    public Instant now() {
      return server.now();
    }

    @Override
    public Logger log() {
      return server.log(id);
    }

    @Override
    public void alarm(String text) {
      alarm = text;
    }

    @Override
    public void clearAlarm() {
      alarm = null;
    }

    @Override
    public Context context(Context.Level level) {
      throw new UnsupportedOperationException("not in the stand-in");
    }

    @Override
    public String variable(String name) {
      return null;
    }

    @Override
    public String secret(String name) {
      return null;
    }

    @Override
    public List<OutputInfo> outputs() {
      return List.of();
    }

    @Override
    public void reply(Message message, HttpReply reply) throws NodeError {
      throw new NodeError("not in the stand-in");
    }

    @Override
    public NodeControl control() {
      throw new IllegalStateException("not in the stand-in");
    }

    @Override
    public JsonNodeFactory json() {
      return JsonNodeFactory.instance;
    }

    @Override
    public List<WaitingMessage> inbox() {
      synchronized (StandInNode.this) {
        requireHandling();
        List<WaitingMessage> list = new ArrayList<>();
        for (Entry e : inbox.values()) {
          if (inHand.contains(e.message.id())) {
            continue;
          }
          StandInMessage m = e.message;
          list.add(new WaitingMessage(m.id(), m.traceId(), m.arrivedAt(), m.arrivalSeq(),
              m.priority(), m.tags(), m.payload(), e.notYet));
        }
        return list;
      }
    }

    @Override
    public Message take(String messageId) {
      synchronized (StandInNode.this) {
        requireHandling();
        Long seq = seqById.get(messageId);
        if (seq == null || inHand.contains(messageId)) {
          return null;
        }
        inHand.add(messageId);
        return inbox.get(seq).message;
      }
    }

    private void requireHandling() {
      if (!handling) {
        throw new IllegalStateException("outside onMessage");
      }
    }

    @Override
    public java.nio.file.Path pluginData() {
      return server.dataDir().resolve("plugin-data");
    }

    @Override
    public void sleep(Duration time) {
      try {
        Thread.sleep(time);
      } catch (InterruptedException e) {
        Thread.currentThread().interrupt();
      }
    }
  }
}
