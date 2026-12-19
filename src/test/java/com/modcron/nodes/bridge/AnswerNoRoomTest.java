// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.bridge;

import static com.modcron.nodes.bridge.TwoServers.await;
import static com.modcron.nodes.bridge.TwoServers.json;
import static org.assertj.core.api.Assertions.assertThat;

import com.modcron.nodes.bridge.standin.BoundedMemory;
import com.modcron.nodes.bridge.standin.StandInNode;
import java.nio.file.Path;
import java.time.Duration;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * An answer's attachments are counted in the Bridge Call's working memory before they are put on
 * the message: with no room there, the call ends on the error output in words, rather than the
 * attachments being held uncounted.
 */
class AnswerNoRoomTest {
  @TempDir Path dir;

  @Test
  void anAnswerWhoseAttachmentsFindNoRoomEndsTheCallInWords() throws Exception {
    try (TwoServers s = new TwoServers(dir)) {
      s.alpha.in("a-in", new BridgeIn.Config("to-beta", "scan", null, null, null),
          (m, reply) -> reply.answer(m.withAttachment("scan.pdf", "application/pdf",
              new byte[3 << 20])));
      StandInNode<?> call = s.beta.call("b-call",
          new BridgeCall.Config("to-alpha", "scan", null, null, Duration.ofSeconds(20)));
      BoundedMemory memory = new BoundedMemory(1L << 20);
      call.memory(memory);
      s.pairAndStart();

      call.send(json("{\"n\": 1}"));
      await(() -> call.errors().size() + call.out().size() == 1, Duration.ofSeconds(20),
          "the call ended");
      assertThat(call.out()).as("answered without its attachments counted").isEmpty();
      assertThat(call.errors().getFirst().what()).startsWith("answered, but this server has no"
          + " room in its working memory for the answer's attachments (3 MB) now: ");
      assertThat(memory.refused()).isEqualTo(1);
      assertThat(memory.held()).isZero();
    }
  }
}
