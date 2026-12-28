// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.bridge.standin;

import com.modcron.bridge.Attachment;
import com.modcron.bridge.Bridge;
import com.modcron.bridge.BridgeAnswer;
import com.modcron.bridge.BridgeEvent;
import com.modcron.bridge.BridgeHandler;
import com.modcron.bridge.protocol.session.Link;
import com.modcron.bridge.protocol.session.Session;
import com.modcron.bridge.protocol.session.Timing;
import jakarta.websocket.CloseReason;
import jakarta.websocket.Endpoint;
import jakarta.websocket.EndpointConfig;
import jakarta.websocket.MessageHandler;
import jakarta.websocket.server.ServerContainer;
import jakarta.websocket.server.ServerEndpointConfig;
import java.io.IOException;
import java.net.URI;
import java.nio.ByteBuffer;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import org.apache.catalina.Context;
import org.apache.catalina.startup.Tomcat;
import org.apache.tomcat.websocket.server.WsSci;

/**
 * An app using the bridge library, for tests: it listens at {@code /modcron-bridge} on its own
 * web port, sends {@code signup} events, takes {@code note} messages, answers {@code
 * create-invite} calls, and calls {@code credit-check} on the Modcron side. It keeps its outbox,
 * ids and keys in its data folder, so it can be stopped and started again from them.
 */
public final class TestApp implements AutoCloseable {
  /**
   * The event the app sends.
   *
   * @param email who signed up
   * @param n a number, for order
   */
  @BridgeEvent(name = "signup", description = "A visitor signed up for updates")
  public record Signup(String email, int n) {}

  /**
   * A note Modcron sends.
   *
   * @param n a number, for order
   */
  public record Note(int n) {}

  /**
   * An invite request.
   *
   * @param email for whom
   */
  public record InviteRequest(String email) {}

  /**
   * An invite.
   *
   * @param link the link
   */
  public record Invite(String link) {}

  /**
   * A credit check, asked of Modcron.
   *
   * @param amount how much
   */
  public record CreditCheck(int amount) {}

  /**
   * Modcron's answer.
   *
   * @param approved whether
   */
  public record CreditAnswer(boolean approved) {}

  /** The handlers: what Modcron's Bridge Out and Bridge Call reach. */
  public final class Handlers {
    /**
     * A note arrived.
     *
     * @param note the note
     */
    @BridgeHandler(name = "note", description = "Keeps a note")
    public void note(Note note) {
      notes.add(note.n());
    }

    /**
     * Makes an invite.
     *
     * @param request for whom
     * @return the invite
     */
    @BridgeHandler(name = "create-invite", description = "Makes an invite link for an email address")
    public Object createInvite(InviteRequest request) {
      Invite invite = new Invite("https://example.com/invite/" + request.email());
      return inviteFiles.isEmpty() ? invite : new BridgeAnswer(invite, inviteFiles);
    }
  }

  private final Path dataDir;
  private final Timing timing;
  private final List<Integer> notes = new CopyOnWriteArrayList<>();
  private final java.util.concurrent.atomic.AtomicInteger accepted =
      new java.util.concurrent.atomic.AtomicInteger();

  /** {@return how many WebSocket connections the app has accepted since it was made} */
  public int accepted() {
    return accepted.get();
  }
  private volatile Bridge bridge;
  private volatile List<Attachment> inviteFiles = List.of();

  /**
   * Has the answer to {@code create-invite} carry these files from now on.
   *
   * @param files the files
   */
  public void answerInvitesWith(Attachment... files) {
    inviteFiles = List.of(files);
  }
  private Tomcat tomcat;
  private int port;

  /**
   * Makes the app; {@link #start} starts it.
   *
   * @param dataDir its data folder
   * @param timing its liveness times
   */
  public TestApp(Path dataDir, Timing timing) {
    this.dataDir = dataDir;
    this.timing = timing;
  }

  /**
   * Starts the app from its files.
   *
   * @throws Exception if it does not start
   */
  public void start() throws Exception {
    Files.createDirectories(dataDir);
    bridge = Bridge.builder().name("test-app").dataDir(dataDir.resolve("bridge"))
        .events(Signup.class).handlers(new Handlers()).timing(timing)
        .firstBusyWait(Duration.ofMillis(50)).build();
    tomcat = new Tomcat();
    Path base = dataDir.resolve("tomcat");
    Files.createDirectories(base);
    tomcat.setBaseDir(base.toString());
    tomcat.setPort(port);
    tomcat.getConnector().setProperty("address", "127.0.0.1");
    Context context = tomcat.addContext("", base.toString());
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
              container.addEndpoint(ServerEndpointConfig.Builder.create(AppSocket.class,
                  "/modcron-bridge").configurator(new ServerEndpointConfig.Configurator() {
                    @Override
                    public <T> T getEndpointInstance(Class<T> type) {
                      return type.cast(new AppSocket(TestApp.this));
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

  /** {@return its web port} */
  public int port() {
    return port;
  }

  /** {@return the library's bridge} */
  public Bridge bridge() {
    return bridge;
  }

  /** {@return the notes taken, in order} */
  public List<Integer> notes() {
    return notes;
  }

  /**
   * {@return a pairing code for Modcron to paste}
   *
   * @param address where Modcron reaches the app
   */
  public String pairingCode(URI address) {
    return bridge.newPairingCode(address).text();
  }

  /** Stops the app; its files stay. */
  public void stop() {
    try {
      if (tomcat != null) {
        tomcat.stop();
        tomcat.destroy();
        tomcat = null;
      }
    } catch (Exception e) {
      throw new IllegalStateException(e);
    }
    if (bridge != null) {
      bridge.close();
      bridge = null;
    }
  }

  @Override
  public void close() {
    stop();
  }

  /** The WebSocket at /modcron-bridge: hands each connection to the library. */
  public static final class AppSocket extends Endpoint {
    private final TestApp app;

    AppSocket(TestApp app) {
      this.app = app;
    }

    @Override
    public void onOpen(jakarta.websocket.Session socket, EndpointConfig config) {
      Bridge bridge = app.bridge;
      if (bridge == null) {
        return;
      }
      app.accepted.incrementAndGet();
      socket.setMaxBinaryMessageBufferSize(70_000);
      Session session = bridge.accept(new Link() {
        @Override
        public CompletableFuture<Void> send(ByteBuffer message) {
          try {
            synchronized (socket) {
              socket.getBasicRemote().sendBinary(message);
            }
            return CompletableFuture.completedFuture(null);
          } catch (IOException | RuntimeException e) {
            return CompletableFuture.failedFuture(e);
          }
        }

        @Override
        public void close(String reason) {
          try {
            socket.close(new CloseReason(CloseReason.CloseCodes.NORMAL_CLOSURE,
                com.modcron.node.WebSocketConnection.closeReason(1000, reason)));
          } catch (IOException e) {
            // gone already
          }
        }
      });
      socket.getUserProperties().put("session", session);
      socket.addMessageHandler(ByteBuffer.class,
          (MessageHandler.Whole<ByteBuffer>) session::received);
    }

    @Override
    public void onClose(jakarta.websocket.Session socket, CloseReason reason) {
      Session session = (Session) socket.getUserProperties().get("session");
      if (session != null) {
        session.linkClosed(reason.getReasonPhrase());
      }
    }
  }
}
