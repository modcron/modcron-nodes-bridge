// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.bridge;

import static com.modcron.nodes.bridge.TwoServers.await;
import static com.modcron.nodes.bridge.TwoServers.json;
import static org.assertj.core.api.Assertions.assertThat;

import com.modcron.bridge.Attachment;
import com.modcron.node.Message;
import com.modcron.nodes.bridge.standin.StandInNode;
import com.modcron.nodes.bridge.standin.StandInServer;
import com.modcron.nodes.bridge.standin.TestApp;
import java.io.IOException;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.List;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * A message holds its attachments by name, so of two of one name only one would stay. An app may
 * answer a Bridge Call with two such: each is on the message, the later one under a free name, and
 * the node log says so.
 */
class AnswerSameNameTest {
  private static final Duration WITHIN = Duration.ofSeconds(20);

  @TempDir Path dir;
  TestApp app;
  StandInServer server;
  StandInNode<?> invites;

  @BeforeEach
  void pair() throws Exception {
    app = new TestApp(dir.resolve("app"), AppTest.FAST);
    app.start();
    String code = app.pairingCode(URI.create("ws://127.0.0.1:" + app.port() + "/modcron-bridge"));
    server = new StandInServer("modcron", dir.resolve("modcron"));
    server.pairing("app", TwoServers.connecting(code));
    invites = server.call("invites", new BridgeCall.Config("app", "create-invite", null, null,
        Duration.ofSeconds(10)));
    server.start();
    await(() -> TwoServers.up(server, "app") && app.bridge().status().isUp(), WITHIN,
        "paired and up");
  }

  @AfterEach
  void stop() throws Exception {
    server.close();
    app.close();
  }

  @Test
  void twoAttachmentsOfOneNameInTheAppsAnswerBothReachTheFlow() throws Exception {
    app.answerInvitesWith(image("first"), image("second"));

    invites.send(json("{\"email\": \"ann@example.com\"}"));

    await(() -> invites.out().size() == 1, WITHIN, "the call was answered");
    assertBoth(invites.out().getFirst().message());
    assertThat(renamed()).singleElement().asString().matches(".* info: The answer to message \\S+"
        + " had two attachments named 'image\\.png': the second is kept as"
        + " 'image \\(2\\)\\.png'");
  }

  @Test
  void aNewNameInTheAnswerDoesNotReplaceAnAttachmentOfTheCall() throws Exception {
    app.answerInvitesWith(image("first"), image("second"));

    invites.deliver(invites.message(json("{\"email\": \"ann@example.com\"}"))
        .withAttachment("image (2).png", "image/png", "asked".getBytes(StandardCharsets.UTF_8)));

    await(() -> invites.out().size() == 1, WITHIN, "the call was answered");
    Message message = invites.out().getFirst().message();
    assertThat(message.attachments().keySet())
        .containsExactly("image (2).png", "image.png", "image (3).png");
    assertThat(text(message, "image (2).png")).isEqualTo("asked");
    assertThat(text(message, "image.png")).isEqualTo("first");
    assertThat(text(message, "image (3).png")).isEqualTo("second");
  }

  private static void assertBoth(Message message) {
    assertThat(message.attachments().keySet()).containsExactly("image.png", "image (2).png");
    assertThat(text(message, "image.png")).isEqualTo("first");
    assertThat(text(message, "image (2).png")).isEqualTo("second");
    assertThat(message.attachments().get("image (2).png").name()).isEqualTo("image (2).png");
  }

  private static String text(Message message, String name) {
    return new String(message.attachments().get(name).copyBytes(), StandardCharsets.UTF_8);
  }

  private List<String> renamed() {
    return server.logLines().stream().filter(l -> l.contains("attachments named")).toList();
  }

  /** A file of the app's own, named {@code image.png} whatever it holds. */
  private Attachment image(String content) throws IOException {
    Path file = Files.writeString(dir.resolve(content + ".bin"), content);
    return new Attachment("image.png", "image/png", file);
  }
}
