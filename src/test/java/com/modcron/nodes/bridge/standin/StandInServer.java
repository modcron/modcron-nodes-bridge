// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.bridge.standin;

import com.modcron.bridge.protocol.Frame;
import com.modcron.node.Attachment;
import com.modcron.node.Hop;
import com.modcron.node.Logger;
import com.modcron.node.Message;
import com.modcron.node.NodeError;
import com.modcron.node.OwnSecrets;
import com.modcron.node.ProcessNode;
import com.modcron.node.WebSocketConnection;
import com.modcron.node.WebSocketHandler;
import com.modcron.nodes.bridge.BridgeCall;
import com.modcron.nodes.bridge.BridgeIn;
import com.modcron.nodes.bridge.BridgeOut;
import com.modcron.nodes.bridge.BridgePairing;
import com.modcron.nodes.bridge.BridgeStatus;
import com.modcron.nodes.bridge.ListeningLink;
import com.modcron.nodes.bridge.NodeLines;
import com.modcron.nodes.bridge.Pairings;
import com.modcron.nodes.bridge.side.Answering;
import com.modcron.nodes.bridge.side.Arrival;
import com.modcron.nodes.bridge.side.ArrivalDetails;
import com.modcron.nodes.bridge.side.Attached;
import com.modcron.nodes.bridge.side.NotTaken;
import com.modcron.nodes.bridge.side.Side;
import com.modcron.nodes.bridge.side.SideHost;
import com.modcron.nodes.bridge.side.Status;
import com.modcron.nodes.bridge.side.Taker;
import jakarta.websocket.CloseReason;
import jakarta.websocket.Endpoint;
import jakarta.websocket.EndpointConfig;
import jakarta.websocket.MessageHandler;
import jakarta.websocket.Session;
import jakarta.websocket.server.ServerContainer;
import jakarta.websocket.server.ServerEndpointConfig;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Predicate;
import org.apache.catalina.Context;
import org.apache.catalina.startup.Tomcat;
import org.apache.tomcat.websocket.server.WsSci;

/**
 * A stand-in for one Modcron server and one namespace, for tests: Bridge pairing services run as
 * {@link Side}s with a {@link SideHost} of the engine's shapes (members, {@code
 * newMessage(Incoming)} and a held caller for Bridge In, {@code offerAgain()}, {@code
 * member.emit} for Bridge Status, {@code statusText}, the service's own secrets and a data
 * folder), Bridge Out and Bridge Call run as {@link StandInNode}s with an inbox on disk, and a
 * WebSocket listener takes {@code /bridge/<path>} as the flows listener would. It can be stopped
 * and started again from its files.
 */
public final class StandInServer implements AutoCloseable {
  /** A host that knows its stand-in server. */
  interface OnServer {
    StandInServer server();
  }

  /** What a Bridge In's flow does with a message that arrived. */
  @FunctionalInterface
  public interface Flow {
    /**
     * Runs the flow.
     *
     * @param message the message, as Bridge In emitted it
     * @param reply the reply connector, for a call
     * @throws Exception the flow failed
     */
    void run(Message message, Reply reply) throws Exception;
  }

  /** A Bridge In's reply connector. */
  public interface Reply {
    /**
     * Answers the waiting call.
     *
     * @param answer the message that reached the reply connector
     */
    void answer(Message answer);

    /**
     * Answers the waiting call with an error.
     *
     * @param words why
     */
    void error(String words);
  }

  /** What a Bridge In emitted. */
  public record Arrived(String nodeId, Message message) {}

  static {
    Pairings.use((host, pairing) -> ((OnServer) host).server().side(pairing));
    NodeLines.use((host, text) -> {
      if (host instanceof OnServer on) {
        on.server().nodeLines.put(host.node().id(), text);
      }
    });
  }

  private final Map<String, String> nodeLines = new ConcurrentHashMap<>();

  /**
   * {@return a node's status line}
   *
   * @param nodeId the node
   */
  public String nodeLine(String nodeId) {
    return nodeLines.get(nodeId);
  }

  private volatile String name;
  private final Path dataDir;
  private final String serverId;
  private final MovableClock clock = new MovableClock();
  private final AtomicLong ids = new AtomicLong();
  private final Map<String, BridgePairing> pairings =
      java.util.Collections.synchronizedMap(new LinkedHashMap<>());
  private final Map<String, StandInNode<?>> senders = new LinkedHashMap<>();
  private final Map<String, BridgeIn.Config> ins =
      java.util.Collections.synchronizedMap(new LinkedHashMap<>());
  /** Moves whenever a node is added or removed, as the engine's members' generation. */
  private final AtomicLong generation = new AtomicLong();
  private final Map<String, Flow> flows = new ConcurrentHashMap<>();
  private final Map<String, BridgeStatus.Config> watchers = new LinkedHashMap<>();
  private final Map<String, Running> running = new ConcurrentHashMap<>();
  private final List<Arrived> arrived = new CopyOnWriteArrayList<>();
  private final List<Arrived> statuses = new CopyOnWriteArrayList<>();
  private final List<String> logLines = new CopyOnWriteArrayList<>();
  private final Set<String> disabled = ConcurrentHashMap.newKeySet();
  private volatile Predicate<String> busy = n -> false;
  private volatile Runnable onTakers = () -> {};
  private volatile com.modcron.node.NodeMemory memory = com.modcron.node.NodeMemory.UNCOUNTED;
  private volatile java.util.function.UnaryOperator<Side.Settings> tuning = s -> s;
  private ScheduledExecutorService timers;
  private Tomcat tomcat;
  private int port;

  /**
   * A running pairing: its side, its listening handler (null when it connects), and the
   * connections that handler took, closed when the pairing stops, as the engine closes an
   * endpoint's connections.
   */
  private record Running(Side side, WebSocketHandler listening, Set<Connection> taken) {
    Running(Side side, WebSocketHandler listening) {
      this(side, listening, ConcurrentHashMap.newKeySet());
    }
  }

  private volatile boolean leaveConnectionsOpenWhenStopped;

  /** From which frame on a new connection's incoming frames are held back; 0: none are. */
  private volatile int holdFramesFrom;
  private final List<Runnable> heldFrames = new ArrayList<>();

  /**
   * Holds back what each new connection to a listening pairing receives, from its {@code n}-th
   * frame on, until {@link #releaseHeldFrames}: a handshake can be stopped half way, the other side
   * already up and this one not yet.
   *
   * @param n the first frame held, counted from 1 per connection; 0 holds none
   */
  public void holdFramesFrom(int n) {
    holdFramesFrom = n;
  }

  /** Hands on the frames held back, in order, and holds no more. */
  public void releaseHeldFrames() {
    List<Runnable> held;
    synchronized (heldFrames) {
      holdFramesFrom = 0;
      held = List.copyOf(heldFrames);
      heldFrames.clear();
    }
    held.forEach(Runnable::run);
  }

  /** {@return how many frames are held back now} */
  public int heldFrames() {
    synchronized (heldFrames) {
      return heldFrames.size();
    }
  }

  /**
   * Leaves the connections a listening pairing took open when it stops, instead of closing them
   * as the engine does: what the pairing does with one on its own is then seen.
   *
   * @param leave whether a stopped pairing's connections stay open
   */
  public void leaveConnectionsOpenWhenStopped(boolean leave) {
    leaveConnectionsOpenWhenStopped = leave;
  }

  /**
   * Makes a stand-in server with its data in a folder (kept across {@link #stop} and {@link
   * #start}).
   *
   * @param name its name
   * @param dataDir its data folder
   * @throws IOException if the folder cannot be used
   */
  public StandInServer(String name, Path dataDir) throws IOException {
    this.name = name;
    this.dataDir = dataDir;
    Files.createDirectories(dataDir);
    Path idFile = dataDir.resolve("server-id");
    if (!Files.exists(idFile)) {
      Files.writeString(idFile, UUID.randomUUID().toString());
    }
    this.serverId = Files.readString(idFile, StandardCharsets.UTF_8).strip();
  }

  /**
   * Renames the server, as its settings may: what each new connection's hello says.
   *
   * @param newName the new name
   */
  public void rename(String newName) {
    name = newName;
  }

  /** {@return its name} */
  public String name() {
    return name;
  }

  /** {@return its id} */
  public String serverId() {
    return serverId;
  }

  /**
   * From now on this server's WebSocket connections send as the engine's do: what a node sends is
   * queued and sent by the connection's own thread, each frame after {@code delay}, and a close is
   * sent at once, dropping what still waits.
   *
   * @param delay the wait before each queued frame goes
   */
  public void queueSendsAsTheEngineDoes(Duration delay) {
    queueDelay = delay;
  }

  /** While set, connections queue what they send (see {@link #queueSendsAsTheEngineDoes}). */
  private volatile Duration queueDelay;

  /** Set by {@link #endInNextSend}: taken by the next send of a connection of this server. */
  private final java.util.concurrent.atomic.AtomicReference<java.util.concurrent.CountDownLatch>
      endInSend = new java.util.concurrent.atomic.AtomicReference<>();

  /**
   * The next frame a WebSocket connection of this server sends waits until {@code go} opens, then
   * the connection ends on that same thread, the frame unsent: as an engine's connection whose
   * send finds the other side cannot keep up ends it while the sender still holds its session's
   * send lock.
   *
   * @param go opened by the test when the send may go on (and end the connection)
   */
  public void endInNextSend(java.util.concurrent.CountDownLatch go) {
    endInSend.set(go);
  }

  /** {@return this server's clock, which a test can move forward} */
  public MovableClock clock() {
    return clock;
  }

  Path dataDir() {
    return dataDir;
  }

  Instant now() {
    return clock.instant();
  }

  String newId(String prefix) {
    return prefix + "-" + serverId.substring(0, 8) + "-" + ids.incrementAndGet() + "-"
        + System.nanoTime();
  }

  Logger log(String who) {
    return new Logger() {
      @Override
      public void debug(String message) {
        // not kept
      }

      @Override
      public void info(String message) {
        logLines.add(who + " info: " + message);
      }

      @Override
      public void warn(String message) {
        logLines.add(who + " warn: " + message);
      }

      @Override
      public void error(String message, Throwable cause) {
        logLines.add(who + " error: " + message + (cause == null ? "" : ": " + cause));
      }
    };
  }

  /** {@return the log lines so far} */
  public List<String> logLines() {
    return logLines;
  }

  // the configuration
  /**
   * Sets up a Bridge pairing service.
   *
   * @param pairing its name
   * @param settings its settings
   */
  public void pairing(String pairing, BridgePairing settings) {
    pairings.put(pairing, settings);
  }

  /**
   * Pastes a pairing code into a pairing's settings without starting it again, as the engine keeps
   * a code set through the Server API: as a secret, read afresh, with no restart.
   *
   * @param pairing its name
   * @param code the code
   */
  public void pasteCode(String pairing, String code) {
    BridgePairing p = pairings.get(pairing);
    pairings.put(pairing, new BridgePairing(p.role(), p.listener(), p.path(), p.address(), code,
        p.otherSideUi(), p.maxMessageMiB(), p.windowMiB()));
  }

  /**
   * Sets up a Bridge Out node.
   *
   * @param id its id
   * @param config its config
   * @return the node
   */
  public StandInNode<BridgeOut.Config> out(String id, BridgeOut.Config config) {
    return sender(id, "bridge-out", new BridgeOut(), config);
  }

  /**
   * Sets up a Bridge Call node.
   *
   * @param id its id
   * @param config its config
   * @return the node
   */
  public StandInNode<BridgeCall.Config> call(String id, BridgeCall.Config config) {
    return sender(id, "bridge-call", new BridgeCall(), config);
  }

  private <C extends Record> StandInNode<C> sender(String id, String type, ProcessNode<C> node,
      C config) {
    StandInNode<C> n = new StandInNode<>(this, id, type, node, config,
        dataDir.resolve("inboxes").resolve(id));
    senders.put(id, n);
    return n;
  }

  /**
   * {@return a Bridge Out or Bridge Call node}
   *
   * @param id its id
   */
  public StandInNode<?> node(String id) {
    return senders.get(id);
  }

  /**
   * Sets up a Bridge In node and its flow.
   *
   * @param id its id
   * @param config its config
   * @param flow what its flow does
   */
  public void in(String id, BridgeIn.Config config, Flow flow) {
    flows.put(id, flow);
    ins.put(id, config);
    generation.incrementAndGet();
  }

  /**
   * Removes a Bridge In, as a deploy without it does: the pairing is not started again, its
   * members' generation moves.
   *
   * @param id its id
   */
  public void removeIn(String id) {
    ins.remove(id);
    generation.incrementAndGet();
  }

  /**
   * Sets up a Bridge Status node.
   *
   * @param id its id
   * @param config its config
   */
  public void status(String id, BridgeStatus.Config config) {
    watchers.put(id, config);
    generation.incrementAndGet();
  }

  /**
   * Disables or enables a node.
   *
   * @param id the node
   * @param off true to disable
   */
  public void disable(String id, boolean off) {
    if (off) {
      disabled.add(id);
    } else {
      disabled.remove(id);
    }
    // as the engine: the node stays a member, only whether it is enabled changes
    generation.incrementAndGet();
  }

  /**
   * Makes Bridge Ins busy (their flows backed up) while a test says so.
   *
   * @param whichNames true for a name whose Bridge In is busy now
   */
  public void busy(Predicate<String> whichNames) {
    busy = whichNames;
  }

  /**
   * Runs something each time a pairing reads what this server's Bridge Ins take, on the thread
   * that reads: a test holds a thread there to force an interleaving.
   *
   * @param hook what runs
   */
  public void onTakers(Runnable hook) {
    onTakers = hook;
  }

  /**
   * Makes every pairing's own secrets refuse to be written or deleted, as the engine refuses a key
   * that may not configure; null writes them again.
   *
   * @param words the refusal's words, or null
   */
  public void refuseSecretWrites(String words) {
    secretsRefusal = words;
  }

  /**
   * {@return the names a pairing keeps in its own secrets, as they are on disk}
   *
   * @param pairing its name
   */
  public List<String> secretNames(String pairing) {
    return new FileSecrets(dataDir.resolve("secrets").resolve(pairing + ".json")).names();
  }

  /**
   * {@return a pairing's own secret as kept, or null}: a test compares it before and after
   *
   * @param pairing its name
   * @param name the secret's name
   */
  public String secret(String pairing, String name) {
    return new FileSecrets(dataDir.resolve("secrets").resolve(pairing + ".json")).get(name)
        .orElse(null);
  }

  private volatile String secretsRefusal;

  /**
   * Makes every pairing's own secrets refuse to be deleted, while writes still go: as the engine's
   * limit on secret writes can refuse the deletes that follow a write that went; null deletes them
   * again.
   *
   * @param words the refusal's words, or null
   */
  public void refuseSecretDeletes(String words) {
    deletesRefusal = words;
  }

  private volatile String deletesRefusal;

  /**
   * Changes how pairings started from now on run: shorter times, for tests.
   *
   * @param change what to change
   */
  public void tune(java.util.function.UnaryOperator<Side.Settings> change) {
    tuning = change;
  }

  /**
   * Gives the pairings this working memory for what they receive.
   *
   * @param newMemory the memory
   */
  public void memory(com.modcron.node.NodeMemory newMemory) {
    memory = newMemory;
  }

  /** {@return what Bridge Ins emitted, in order} */
  public List<Arrived> arrived() {
    return arrived;
  }

  /** {@return what Bridge Status nodes emitted, in order} */
  public List<Arrived> statuses() {
    return statuses;
  }

  /**
   * {@return the running side of a pairing}
   *
   * @param pairing its name
   * @throws NodeError when it does not run
   */
  public Side side(String pairing) throws NodeError {
    Running r = running.get(pairing);
    if (r == null) {
      throw new NodeError("The pairing '" + pairing + "' is not running");
    }
    return r.side();
  }

  /**
   * {@return a pairing's status line}
   *
   * @param pairing its name
   */
  public String statusText(String pairing) {
    return texts.get(pairing);
  }

  private final Map<String, String> texts = new ConcurrentHashMap<>();

  /**
   * {@return the text with every own secret value of 4 characters or more blanked, as the engine
   * blanks status lines, logs and events}
   */
  String blankSecrets(String text) {
    if (text == null) {
      return null;
    }
    String out = text;
    for (String pairing : List.copyOf(pairings.keySet())) {
      FileSecrets kept = new FileSecrets(dataDir.resolve("secrets").resolve(pairing + ".json"));
      for (String name : kept.names()) {
        String value = kept.get(name).orElse("");
        if (value.length() >= 4) {
          out = out.replace(value, "*****");
        }
      }
    }
    return out;
  }

  /**
   * {@return every own secret value of every pairing of this server}
   */
  public List<String> secretValues() {
    List<String> values = new ArrayList<>();
    for (String pairing : List.copyOf(pairings.keySet())) {
      FileSecrets kept = new FileSecrets(dataDir.resolve("secrets").resolve(pairing + ".json"));
      for (String name : kept.names()) {
        kept.get(name).ifPresent(values::add);
      }
    }
    return values;
  }
  private final java.util.concurrent.atomic.AtomicInteger accepted =
      new java.util.concurrent.atomic.AtomicInteger();

  /**
   * {@return how many connections a listening pairing has taken that are not closed yet}
   *
   * @param pairing its name
   */
  public int openConnections(String pairing) {
    return running.get(pairing).taken().size();
  }

  /** {@return how many WebSocket connections its bridge endpoint has accepted since it started} */
  public int accepted() {
    return accepted.get();
  }

  /** {@return the port of its flows listener} */
  public int port() {
    return port;
  }

  /**
   * {@return the address of a listening pairing on this server}
   *
   * @param path its path
   */
  public String address(String path) {
    return "ws://127.0.0.1:" + port + "/bridge/" + path;
  }

  // running
  /**
   * Starts the listener, then the pairings, then the nodes.
   *
   * @throws Exception if something does not start
   */
  public void start() throws Exception {
    start(Duration.ZERO);
  }

  /**
   * Starts it, the pairings only after the nodes and a while later, as an engine whose links start
   * on their own may (the nodes are offered their saved messages first).
   *
   * @param pairingsAfter how long after the nodes the pairings start; zero: before them
   * @throws Exception if something does not start
   */
  public void start(Duration pairingsAfter) throws Exception {
    timers = Executors.newSingleThreadScheduledExecutor();
    startListener();
    if (pairingsAfter.isZero()) {
      for (String pairing : pairings.keySet()) {
        startPairing(pairing);
      }
    }
    for (StandInNode<?> node : senders.values()) {
      node.start();
    }
    if (!pairingsAfter.isZero()) {
      Thread.sleep(pairingsAfter.toMillis());
      for (String pairing : pairings.keySet()) {
        startPairing(pairing);
      }
    }
    for (Running r : running.values()) {
      r.side().membersChanged();
    }
  }

  /**
   * Starts (or starts again) one pairing, with its settings now.
   *
   * @param pairing its name
   * @throws NodeError if it does not start
   */
  public void startPairing(String pairing) throws NodeError {
    BridgePairing settings = pairings.get(pairing);
    Side side = new Side(new Host(pairing),
        tuning.apply(settings.sideSettings(memory.share())), clock);
    running.put(pairing, new Running(side,
        settings.roleOrDefault() == Side.Role.LISTEN ? new ListeningLink(side) : null));
    side.start();
  }

  /**
   * Stops one pairing.
   *
   * @param pairing its name
   */
  public void stopPairing(String pairing) {
    Running r = running.remove(pairing);
    if (r != null) {
      r.side().close();
      if (!leaveConnectionsOpenWhenStopped) {
        for (Connection c : List.copyOf(r.taken())) {
          c.close(1013, "The endpoint stopped: connect again shortly"); // as the engine
          r.taken().remove(c);
        }
      }
    }
  }

  /**
   * Changes a pairing's settings and restarts it, as a deploy does.
   *
   * @param pairing its name
   * @param settings the new settings
   * @throws NodeError if it does not start
   */
  public void redeployPairing(String pairing, BridgePairing settings) throws NodeError {
    stopPairing(pairing);
    pairings.put(pairing, settings);
    startPairing(pairing);
    running.get(pairing).side().membersChanged();
  }

  private volatile java.util.function.Consumer<String> afterSecretRead = name -> {};

  /**
   * Runs after each read of a pairing secret, before the reader has the value.
   *
   * @param then given the secret's name
   */
  public void afterSecretRead(java.util.function.Consumer<String> then) {
    afterSecretRead = then;
  }

  private final Map<String, OwnSecrets> keptSecrets = new ConcurrentHashMap<>();

  /**
   * {@return the secrets the running pairing reads and writes, for a test that changes them behind
   * its back}
   *
   * @param pairing its name
   */
  public OwnSecrets secrets(String pairing) {
    return keptSecrets.get(pairing);
  }

  private volatile boolean refuseNudges;

  /**
   * Makes every nudge ({@code offerAgain}) do nothing while set, as the engine's does while a
   * node's nudged message still waits (it returns false).
   *
   * @param refuse whether nudges do nothing
   */
  public void refuseNudges(boolean refuse) {
    refuseNudges = refuse;
  }

  /** Stops the nodes, the pairings and the listener; everything kept stays on disk. */
  public void stop() {
    for (StandInNode<?> node : senders.values()) {
      node.close();
    }
    for (String pairing : List.copyOf(running.keySet())) {
      stopPairing(pairing);
    }
    try {
      if (tomcat != null) {
        tomcat.stop();
        tomcat.destroy();
        tomcat = null;
      }
    } catch (Exception e) {
      throw new IllegalStateException(e);
    }
    if (timers != null) {
      timers.shutdownNow();
    }
  }

  @Override
  public void close() {
    stop();
  }

  private void startListener() throws Exception {
    tomcat = new Tomcat();
    Path base = dataDir.resolve("tomcat");
    Files.createDirectories(base);
    tomcat.setBaseDir(base.toString());
    tomcat.setPort(port);
    tomcat.getConnector().setProperty("address", "127.0.0.1");
    Context context = tomcat.addContext("", base.toString());
    // the WebSocket filter runs only for a request some servlet would take
    Tomcat.addServlet(context, "none", new jakarta.servlet.http.HttpServlet() {
      private static final long serialVersionUID = 1L;
    }).addMapping("/");
    context.addServletContainerInitializer(new WsSci(), null);
    context.addServletContainerInitializer((classes, servletContext) ->
        servletContext.addListener(new jakarta.servlet.ServletContextListener() {
          @Override
          public void contextInitialized(jakarta.servlet.ServletContextEvent event) {
            ServerContainer container = (ServerContainer) event.getServletContext()
                .getAttribute(ServerContainer.class.getName());
            try {
              container.addEndpoint(ServerEndpointConfig.Builder.create(Socket.class,
                  "/bridge/{path}").configurator(new ServerEndpointConfig.Configurator() {
                    @Override
                    public <T> T getEndpointInstance(Class<T> type) {
                      return type.cast(new Socket(StandInServer.this));
                    }
                  }).build());
            } catch (jakarta.websocket.DeploymentException e) {
              throw new IllegalStateException(e);
            }
          }
        }), null);
    tomcat.start();
    port = tomcat.getConnector().getLocalPort();
  }

  /** The WebSocket endpoint at /bridge/{path}: hands the connection to the pairing's side. */
  public static final class Socket extends Endpoint {
    private final StandInServer server;

    Socket(StandInServer server) {
      this.server = server;
    }

    @Override
    public void onOpen(Session session, EndpointConfig config) {
      String path = session.getPathParameters().get("path");
      Running taking = server.listening(path);
      WebSocketHandler handler = taking == null ? null : taking.listening();
      if (handler == null) {
        try {
          session.close(new CloseReason(CloseReason.CloseCodes.CANNOT_ACCEPT,
              "no pairing listens at /bridge/" + path));
        } catch (IOException e) {
          // gone already
        }
        return;
      }
      server.accepted.incrementAndGet();
      session.setMaxBinaryMessageBufferSize(70_000);
      Connection connection = new Connection(session, path, server.queueDelay, server.endInSend);
      connection.taker = taking;
      session.getUserProperties().put("connection", connection);
      taking.taken().add(connection);
      int holdFrom = server.holdFramesFrom;
      java.util.concurrent.atomic.AtomicInteger frames =
          new java.util.concurrent.atomic.AtomicInteger();
      session.addMessageHandler(ByteBuffer.class, (MessageHandler.Whole<ByteBuffer>) data -> {
        byte[] bytes = new byte[data.remaining()];
        data.get(bytes);
        if (holdFrom > 0 && frames.incrementAndGet() >= holdFrom) {
          synchronized (server.heldFrames) {
            if (server.holdFramesFrom > 0) {
              server.heldFrames.add(() -> handler.binary(connection, bytes));
              return;
            }
          }
        }
        handler.binary(connection, bytes);
      });
      session.addMessageHandler(String.class,
          (MessageHandler.Whole<String>) text -> handler.text(connection, text));
      handler.opened(server.refusable(connection));
      connection.handler = handler;
      if (!server.running.containsValue(taking) && !server.leaveConnectionsOpenWhenStopped) {
        connection.close(1013, "The endpoint stopped: connect again shortly"); // stopped meanwhile
      }
    }

    @Override
    public void onClose(Session session, CloseReason reason) {
      Connection connection = (Connection) session.getUserProperties().get("connection");
      if (connection != null && connection.taker != null) {
        connection.taker.taken().remove(connection);
      }
      if (connection != null && connection.handler != null) {
        connection.handler.closed(connection, reason.getCloseCode().getCode(),
            reason.getReasonPhrase());
      }
    }

    @Override
    public void onError(Session session, Throwable error) {
      // onClose follows
    }
  }

  /** A WebSocket connection as Node API's handlers see one. */
  private static final class Connection implements WebSocketConnection {
    private final Session session;
    private final String path;
    /** The wait before each queued frame, or null: sent at once, on the caller's thread. */
    private final Duration queueDelay;
    private final java.util.concurrent.LinkedBlockingQueue<byte[]> queued =
        new java.util.concurrent.LinkedBlockingQueue<>();
    volatile WebSocketHandler handler;
    /** The pairing that took it. */
    volatile Running taker;
    private final java.util.concurrent.atomic.AtomicReference<
        java.util.concurrent.CountDownLatch> endInSend;

    Connection(Session session, String path, Duration queueDelay,
        java.util.concurrent.atomic.AtomicReference<java.util.concurrent.CountDownLatch>
            endInSend) {
      this.session = session;
      this.path = path;
      this.queueDelay = queueDelay;
      this.endInSend = endInSend;
      if (queueDelay != null) {
        Thread.ofVirtual().name("stand-in-sender").start(this::sendQueued);
      }
    }

    /** The connection's own sender, as the engine's: frames in order, each after the delay. */
    private void sendQueued() {
      try {
        while (session.isOpen()) {
          byte[] frame = queued.poll(50, java.util.concurrent.TimeUnit.MILLISECONDS);
          if (frame != null) {
            Thread.sleep(queueDelay);
            sendNow(frame);
          }
        }
      } catch (InterruptedException e) {
        Thread.currentThread().interrupt();
      }
    }

    @Override
    public String id() {
      return session.getId();
    }

    @Override
    public String path() {
      return path;
    }

    @Override
    public Map<String, String> query() {
      return Map.of();
    }

    @Override
    public Map<String, List<String>> headers() {
      return Map.of();
    }

    @Override
    public boolean isOpen() {
      return session.isOpen();
    }

    @Override
    public boolean send(String text) {
      return false;
    }

    @Override
    public boolean send(byte[] data) {
      java.util.concurrent.CountDownLatch go = endInSend.getAndSet(null);
      if (go != null) {
        try {
          go.await();
        } catch (InterruptedException e) {
          Thread.currentThread().interrupt();
        }
        WebSocketHandler h = handler;
        if (h != null) {
          h.closed(this, 1013, "the remote did not read what was sent to it");
        }
        return false;
      }
      if (queueDelay != null) {
        return session.isOpen() && queued.offer(data.clone());
      }
      return sendNow(data);
    }

    private synchronized boolean sendNow(byte[] data) {
      try {
        session.getBasicRemote().sendBinary(ByteBuffer.wrap(data));
        return true;
      } catch (IOException | RuntimeException e) {
        return false;
      }
    }

    @Override
    public void close() {
      close(1000, "");
    }

    @Override
    public void close(int code, String reason) {
      queued.clear(); // as the engine: the close goes at once, what still waits is dropped
      try {
        session.close(new CloseReason(CloseReason.CloseCodes.getCloseCode(code),
            WebSocketConnection.closeReason(code, reason)));
      } catch (IOException | RuntimeException e) {
        // gone already
      }
    }
  }

  private Running listening(String path) {
    for (Map.Entry<String, Running> e : running.entrySet()) {
      BridgePairing settings = pairings.get(e.getKey());
      if (e.getValue().listening() != null && ("/" + path).equals(settings.path())) {
        return e.getValue();
      }
    }
    return null;
  }

  private volatile String refusedSend;

  /**
   * Makes the connections of this server's listener take no frame: {@code trySend} answers so,
   * and on a Node API without it {@code send} answers false.
   *
   * @param result the name of the {@code SendResult}, or null: frames are taken again
   */
  public void refuseSends(String result) {
    refusedSend = result;
  }

  private WebSocketConnection refusable(WebSocketConnection connection) {
    return SendResults.connection(connection, () -> refusedSend);
  }

  /** Cuts every bridge connection of this server at once, as a network failure would. */
  public void cutConnections() {
    for (Running r : running.values()) {
      r.side().cut();
    }
  }

  // what the engine gives a pairing
  private final class Host implements SideHost {
    private final String pairing;
    private final OwnSecrets secrets;

    Host(String pairing) {
      this.pairing = pairing;
      this.secrets = new FileSecrets(dataDir.resolve("secrets").resolve(pairing + ".json"));
      keptSecrets.put(pairing, secrets);
    }

    @Override
    public String serverId() {
      return serverId;
    }

    @Override
    public String serverName() {
      return name;
    }

    @Override
    public String pairingName() {
      return pairing;
    }

    @Override
    public long membersGeneration() {
      return generation.get();
    }

    @Override
    public String pastedCodeNow() {
      BridgePairing now = pairings.get(pairing);
      return now == null ? null : now.pairingCode();
    }

    @Override
    public List<Taker> takers() {
      onTakers.run();
      List<Taker> takers = new ArrayList<>();
      Map<String, BridgeIn.Config> now;
      synchronized (ins) {
        now = new LinkedHashMap<>(ins);
      }
      now.forEach((id, config) -> {
        if (pairing.equals(config.pairing())) {
          takers.add(new Taker(id, config.name(), config.description(), config.example(),
              !disabled.contains(id), ArrivalDetails.of(config.arrivalDetails())));
        }
      });
      return takers;
    }

    @Override
    public void hand(Taker taker, Arrival arrival, Duration deadline, Answering answering)
        throws NotTaken {
      if (busy.test(taker.name())) {
        throw new NotTaken(Frame.Result.BUSY, "the flow of '" + taker.name() + "' is backed up");
      }
      // newMessage(Incoming): a new local id, the same trace, the hops it made, then its own hop
      List<Hop> history = new ArrayList<>();
      for (Frame.Hop hop : arrival.history()) {
        // as the engine's adapter: the hop keeps the server or app it was made on, its kind as type
        history.add(new Hop(hop.node(), hop.node(), hop.kind().wire(), "", hop.at(), null,
            Set.of(), 5, Map.of(), null, hop.id(), hop.name()));
      }
      // as the engine's adapter: what arrived leaves the lease it is counted in, not copied
      Map<String, Attachment> attachments = new LinkedHashMap<>();
      long counted = 0;
      for (Attached a : arrival.attachments()) {
        byte[] received = a.receivedArray();
        Attachment made = null;
        if (received.length > 0 && arrival.lease() != null) {
          try {
            made = arrival.lease().attachment(a.name(), a.contentType(), received);
          } catch (UnsupportedOperationException e) {
            // uncounted memory makes no attachments: the message takes the bytes itself
          }
        }
        if (made != null) {
          counted += received.length;
        }
        attachments.put(a.name(), made != null ? made
            : BytesAttachment.givenUp(a.name(), a.contentType(), received));
      }
      long inTheFlow = counted;
      Set<String> tags = new LinkedHashSet<>();
      arrival.tags().forEach((k, v) -> tags.add(v.isEmpty() ? k : k + "=" + v));
      StandInMessage message = new StandInMessage(newId("m"), null, arrival.traceId(),
          arrival.payload(), tags, Math.clamp(arrival.priority(), 0, 9), attachments, null,
          history, null, 0).withHop(new Hop(taker.memberId(), taker.memberId(), "bridge-in",
              "out", now(), arrival.payload(), tags, 5, Map.of()));
      arrived.add(new Arrived(taker.memberId(), message));
      Flow flow = flows.get(taker.memberId());
      Reply reply = reply(answering, deadline);
      Thread.ofVirtual().start(() -> {
        try {
          flow.run(message, reply);
        } catch (Exception e) {
          reply.error("the flow failed: " + e.getMessage());
        } finally {
          // the engine counts a message's attachments until it leaves the flow
          if (inTheFlow > 0 && memory instanceof BoundedMemory bounded) {
            bounded.leftTheFlow(inTheFlow);
          }
        }
      });
    }

    private Reply reply(Answering answering, Duration deadline) {
      if (answering == null) {
        return new Reply() {
          @Override
          public void answer(Message answer) {
            // a send: nobody waits
          }

          @Override
          public void error(String words) {
            // a send: nobody waits
          }
        };
      }
      // after the sender's own time-out, as in a real call: the sender's words come first (the
      // timer fires 500 ms after the deadline)
      var _ = timers.schedule(() -> answering.error("no answer within the caller's time"),
          deadline.plusMillis(500).toNanos(), TimeUnit.NANOSECONDS);
      return new Reply() {
        @Override
        public void answer(Message answer) {
          List<Attached> attachments = new ArrayList<>();
          answer.attachments().values().forEach(a -> attachments.add(new Attached(a.name(),
              a.contentType(), a.asReadOnlyBuffer())));
          Map<String, String> tags = new LinkedHashMap<>();
          answer.tags().forEach(t -> tags.put(t, ""));
          answering.answer(answer.payload(), tags, attachments);
        }

        @Override
        public void error(String words) {
          answering.error(words);
        }
      };
    }

    @Override
    public void offerAgain(String memberId) {
      StandInNode<?> node = senders.get(memberId);
      if (node != null && !refuseNudges) {
        node.offerAgain();
      }
    }

    @Override
    public List<String> senders() {
      List<String> list = new ArrayList<>();
      senders.forEach((id, node) -> {
        Object config = node.config();
        String p = config instanceof BridgeOut.Config o ? o.pairing()
            : ((BridgeCall.Config) config).pairing();
        if (pairing.equals(p)) {
          list.add(id);
        }
      });
      return list;
    }

    @Override
    public List<String> watchers() {
      List<String> list = new ArrayList<>();
      watchers.forEach((id, config) -> {
        if (pairing.equals(config.pairing())) {
          list.add(id);
        }
      });
      return list;
    }

    @Override
    public boolean emitStatus(String memberId, Status status) {
      var payload = tools.jackson.databind.node.JsonNodeFactory.instance.objectNode();
      payload.put("pairing", status.pairing());
      payload.put("state", status.state().word());
      if (status.otherSide() != null) {
        payload.putObject("otherSide").put("kind", status.otherSide().kind())
            .put("name", status.otherSide().name()).put("id", status.otherSide().id());
      }
      payload.put("since", status.since().toString());
      if (status.reason() != null) {
        payload.put("reason", status.reason());
      }
      statuses.add(new Arrived(memberId, new StandInMessage(newId("m"), null, newId("t"),
          payload, Set.of(), 5, Map.of(), null, List.of(), null, 0)));
      return true;
    }

    @Override
    public void statusText(String text) {
      texts.put(pairing, blankSecrets(text));
    }

    @Override
    public OwnSecrets secrets() {
      return new OwnSecrets() {
        @Override
        public Optional<String> get(String name) {
          Optional<String> value = secrets.get(name);
          afterSecretRead.accept(name);
          return value;
        }

        @Override
        public void put(String name, String value) throws NodeError {
          refuseIfSo();
          secrets.put(name, value);
        }

        @Override
        public boolean delete(String name) throws NodeError {
          refuseIfSo();
          String words = deletesRefusal;
          if (words != null) {
            throw new NodeError(words);
          }
          return secrets.delete(name);
        }

        @Override
        public List<String> names() {
          return secrets.names();
        }
      };
    }

    private void refuseIfSo() throws NodeError {
      String words = secretsRefusal;
      if (words != null) {
        throw new NodeError(words);
      }
    }

    @Override
    public Path data() {
      Path folder = dataDir.resolve("pairings").resolve(pairing);
      try {
        Files.createDirectories(folder);
      } catch (IOException e) {
        throw new java.io.UncheckedIOException(e);
      }
      return folder;
    }

    @Override
    public com.modcron.node.NodeMemory memory() {
      return memory;
    }

    @Override
    public Logger log() {
      return StandInServer.this.log("pairing " + pairing);
    }
  }
}
