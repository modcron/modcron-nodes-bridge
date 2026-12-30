// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.bridge;

import static com.modcron.nodes.bridge.TwoServers.await;
import static com.modcron.nodes.bridge.TwoServers.up;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowable;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

import com.modcron.bridge.protocol.session.Dialler;
import com.modcron.bridge.protocol.session.Link;
import com.modcron.bridge.protocol.session.Timing;
import com.modcron.node.Registration;
import com.modcron.node.WebSocketConnection;
import com.modcron.node.WebSocketHandler;
import com.modcron.node.WebSocketSource;
import com.modcron.nodes.bridge.standin.SendResults;
import java.lang.reflect.Proxy;
import java.net.URI;
import java.nio.ByteBuffer;
import java.nio.file.Path;
import java.time.Duration;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

/**
 * A frame the server does not take, on each of the two links: the words say whether the server has no
 * memory to send or the connection closed. Only a Node API with {@code trySend} can say the former;
 * the closed connection is tried on every Node API, through {@code send} on an older one.
 */
class NoRoomToSendTest {
  @TempDir Path dir;

  private static void assumeTheServerCanSay(String result) {
    assumeTrue(SendResults.type() != null || result.equals("NOT_OPEN"), "Node API before 0.25");
  }

  @ParameterizedTest
  @CsvSource({"NO_ROOM, the server has no memory to send now",
      "NOT_OPEN, the connection closed"})
  void theListeningLinkSaysWhyAndComesUpAgain(String result, String words) throws Exception {
    assumeTheServerCanSay(result);
    try (TwoServers s = new TwoServers(dir)) {
      s.alpha.tune(t -> t.times(new Timing(Duration.ofMillis(200), Duration.ofSeconds(5)),
          Duration.ofMillis(50), Duration.ofMillis(100)));
      s.alpha.status("a-status", new BridgeStatus.Config("to-beta"));
      s.pairAndStart();

      s.alpha.refuseSends(result);
      await(() -> s.alpha.statuses().stream()
          .anyMatch(a -> a.message().payload().path("reason").asString("")
              .equals("the connection failed: " + words)), Duration.ofSeconds(30),
          "Bridge Status says " + words);

      s.alpha.refuseSends(null);
      await(() -> up(s.alpha, "to-beta") && up(s.beta, "to-alpha"), Duration.ofSeconds(60),
          "up again");
    }
  }

  @ParameterizedTest
  @CsvSource({"NO_ROOM, the server has no memory to send now",
      "NOT_OPEN, the connection is closed"})
  void theDiallingLinkSaysWhy(String result, String words) throws Exception {
    assumeTheServerCanSay(result);
    AtomicReference<WebSocketHandler> handler = new AtomicReference<>();
    WebSocketSource sockets = new WebSocketSource() {
      @Override
      public Registration listen(String path, WebSocketHandler h) {
        throw new UnsupportedOperationException();
      }

      @Override
      public Registration connect(URI url, Map<String, String> headers, WebSocketHandler h) {
        handler.set(h);
        return () -> {};
      }
    };
    Dialler.Inbound inbound = new Dialler.Inbound() {
      @Override
      public void received(ByteBuffer message) {}

      @Override
      public void ended(String reason) {}
    };
    var opening = new EngineDialler(sockets).dial(URI.create("ws://other/bridge"),
        Duration.ofSeconds(5), inbound);
    // a connection that only has to refuse a frame
    WebSocketConnection bare = (WebSocketConnection) Proxy.newProxyInstance(
        WebSocketConnection.class.getClassLoader(), new Class<?>[] {WebSocketConnection.class},
        (proxy, method, args) -> {
          throw new UnsupportedOperationException(method.getName());
        });
    handler.get().opened(SendResults.connection(bare, () -> result));
    Link link = opening.get(5, TimeUnit.SECONDS);

    Throwable failed =
        catchThrowable(() -> link.send(ByteBuffer.wrap(new byte[1])).get(5, TimeUnit.SECONDS));

    assertThat(failed).hasRootCauseMessage(words);
  }
}
