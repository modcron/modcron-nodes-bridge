// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.bridge;

import static com.modcron.nodes.bridge.TwoServers.await;
import static com.modcron.nodes.bridge.TwoServers.up;
import static org.assertj.core.api.Assertions.assertThat;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.WebSocket;
import java.nio.file.Path;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** The protocol sends binary messages only: what a text message does to the listener. */
class TextFrameTest {
  @TempDir Path dir;

  @Test
  void aTextMessageToTheListenerClosesThatConnectionInWordsAndLeavesThePairingAsItWas()
      throws Exception {
    try (TwoServers s = new TwoServers(dir); HttpClient http = HttpClient.newHttpClient()) {
      s.pairAndStart();
      await(() -> s.alpha.openConnections("to-beta") == 1, Duration.ofSeconds(20), "one open");
      int accepted = s.alpha.accepted();
      List<String> kept = kept(s);
      CompletableFuture<String> closed = new CompletableFuture<>();
      WebSocket client = http.newWebSocketBuilder()
          .buildAsync(URI.create(s.alpha.address("beta")), new WebSocket.Listener() {
            @Override
            public CompletionStage<?> onClose(WebSocket socket, int status, String reason) {
              closed.complete(status + " " + reason);
              return null;
            }

            @Override
            public void onError(WebSocket socket, Throwable error) {
              closed.completeExceptionally(error);
            }
          }).get(20, TimeUnit.SECONDS);

      client.sendText("hello", true).get(20, TimeUnit.SECONDS);

      assertThat(closed.get(20, TimeUnit.SECONDS))
          .isEqualTo("1000 a bridge carries binary messages only");
      await(() -> s.alpha.openConnections("to-beta") == 1, Duration.ofSeconds(20), "closed");
      assertThat(s.alpha.accepted()).isEqualTo(accepted + 1);
      assertThat(s.alpha.arrived()).isEmpty();
      assertThat(kept(s)).isEqualTo(kept);
      assertThat(up(s.alpha, "to-beta")).isTrue();
      assertThat(up(s.beta, "to-alpha")).isTrue();
    }
  }

  private static List<String> kept(TwoServers s) {
    return s.alpha.secretNames("to-beta").stream().sorted()
        .map(name -> name + "=" + s.alpha.secret("to-beta", name)).toList();
  }
}
