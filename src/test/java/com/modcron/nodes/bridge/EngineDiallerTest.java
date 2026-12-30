// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.bridge;

import static org.assertj.core.api.Assertions.assertThat;

import com.modcron.bridge.protocol.session.Dialler;
import com.modcron.bridge.protocol.session.Link;
import com.modcron.node.Registration;
import com.modcron.node.WebSocketConnection;
import com.modcron.node.WebSocketHandler;
import com.modcron.node.WebSocketSource;
import java.net.URI;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;

/**
 * A connecting pairing's link on the engine's WebSockets: a close ends the connection for the
 * session at once, so the connector dials again without waiting for a close a dead link never
 * sends; the socket itself is closed once the other side has closed it (it has read what was sent
 * last, an Unpair's bye) or after the wait, in the background; what still arrives on it reaches
 * nothing.
 */
class EngineDiallerTest {
  private static final Duration WAIT = Duration.ofSeconds(3);

  /** What happens on the one connection, in order. */
  private final List<String> seen = new CopyOnWriteArrayList<>();
  /** The code and words of each close that gave them. */
  private final List<String> closedWith = new CopyOnWriteArrayList<>();
  private volatile WebSocketHandler handler;
  private final Connection connection = new Connection();

  private final class Connection implements WebSocketConnection {
    @Override public String id() { return "c1"; }
    @Override public String path() { return "ws://other/bridge"; }
    @Override public Map<String, String> query() { return Map.of(); }
    @Override public Map<String, List<String>> headers() { return Map.of(); }
    @Override public boolean isOpen() { return true; }
    @Override public boolean send(String text) { return false; }
    @Override public boolean send(byte[] data) {
      seen.add("sent " + new String(data, StandardCharsets.UTF_8));
      return true;
    }
    @Override public void close() { seen.add("socket closed"); }
    @Override public void close(int code, String reason) {
      closedWith.add(code + " " + reason);
      seen.add("socket closed");
    }
  }

  private final WebSocketSource sockets = new WebSocketSource() {
    @Override
    public Registration listen(String path, WebSocketHandler h) {
      throw new UnsupportedOperationException();
    }

    @Override
    public Registration connect(URI url, Map<String, String> headers, WebSocketHandler h) {
      handler = h;
      return () -> {};
    }
  };

  private final Dialler.Inbound inbound = new Dialler.Inbound() {
    @Override
    public void received(ByteBuffer message) {
      seen.add("received " + StandardCharsets.UTF_8.decode(message));
    }

    @Override
    public void ended(String reason) {
      seen.add("ended " + reason);
    }
  };

  private Link open() throws Exception {
    var link = new EngineDialler(sockets, WAIT).dial(URI.create("ws://other/bridge"),
        Duration.ofSeconds(5), inbound);
    handler.opened(connection);
    return link.get(1, TimeUnit.SECONDS);
  }

  private static void await(java.util.function.BooleanSupplier done, String what) {
    TwoServers.await(done, WAIT.plusSeconds(5), what);
  }

  /** A link gone silent: its close ends it for the session at once, not after the wait. */
  @Test
  void aCloseOnASilentLinkEndsItAtOnce() throws Exception {
    Link link = open();
    long start = System.nanoTime();
    link.close("no word from the other side within 800 ms");
    long tookMs = (System.nanoTime() - start) / 1_000_000;
    assertThat(seen).containsExactly("ended no word from the other side within 800 ms");
    assertThat(tookMs).as("ms until ended").isLessThan(WAIT.toMillis() / 3);
    // the socket is closed after the wait, in the background, with no word from the other side
    await(() -> seen.contains("socket closed"), "the socket closed after the wait");
    assertThat(seen).containsExactly("ended no word from the other side within 800 ms",
        "socket closed");
  }

  /**
   * An Unpair's close: the bye is sent, the connection is over for the session at once, and the
   * socket is closed only once the other side has closed it, having read the bye.
   */
  @Test
  void anUnpairsByeIsReadBeforeTheSocketIsClosed() throws Exception {
    Link link = open();
    link.send(ByteBuffer.wrap("bye unpaired".getBytes(StandardCharsets.UTF_8))).get(1,
        TimeUnit.SECONDS);
    link.close("unpaired here");
    Thread.sleep(WAIT.toMillis() / 3);
    assertThat(seen).as("not closed under the bye").containsExactly("sent bye unpaired",
        "ended unpaired here");
    handler.closed(connection, 1000, "the other side read the bye");
    await(() -> seen.contains("socket closed"), "closed after the other side's close");
    assertThat(seen).containsExactly("sent bye unpaired", "ended unpaired here", "socket closed");
  }

  /** What arrives on a connection after it ended for the session reaches nothing. */
  @Test
  void nothingFromAnEndedConnectionReachesTheSession() throws Exception {
    Link link = open();
    handler.binary(connection, "before".getBytes(StandardCharsets.UTF_8));
    link.close("replaced by a newer connection");
    handler.binary(connection, "late".getBytes(StandardCharsets.UTF_8));
    handler.closed(connection, 1000, "closed");
    await(() -> seen.contains("socket closed"), "closed after the other side's close");
    assertThat(seen).containsExactly("received before", "ended replaced by a newer connection",
        "socket closed");
  }

  /** The protocol sends binary messages only. */
  @Test
  void aTextMessageClosesTheConnectionInWordsAndNothingReachesTheSession() throws Exception {
    open();
    handler.text(connection, "hello");
    assertThat(closedWith).containsExactly("1000 a bridge carries binary messages only");
    assertThat(seen).containsExactly("socket closed");
    // the engine then tells of the close: the session ends with the same words
    handler.closed(connection, 1000, "a bridge carries binary messages only");
    assertThat(seen).containsExactly("socket closed",
        "ended a bridge carries binary messages only");
  }
}
