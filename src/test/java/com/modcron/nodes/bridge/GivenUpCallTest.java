// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.bridge;

import static com.modcron.nodes.bridge.TwoServers.await;
import static com.modcron.nodes.bridge.TwoServers.json;
import static org.assertj.core.api.Assertions.assertThat;

import com.modcron.nodes.bridge.side.Side;
import com.modcron.nodes.bridge.standin.BoundedMemory;
import com.modcron.nodes.bridge.standin.StandInNode;
import java.nio.file.Path;
import java.time.Duration;
import java.util.function.UnaryOperator;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * A call the receiving side cannot take for want of working memory is answered busy, and its name
 * is held so nothing later to that name overtakes it. When the call's time runs out the caller
 * gives it up and never sends it again: the name is free for the next message, on the same
 * connection.
 */
class GivenUpCallTest {
  private static final Duration WITHIN = Duration.ofSeconds(30);

  @TempDir Path dir;

  @Test
  void aCallGivenUpForWantOfRoomLeavesItsNameFreeForTheNextOne() throws Exception {
    try (TwoServers s = new TwoServers(dir)) {
      BoundedMemory memory = new BoundedMemory(4L << 20);
      s.alpha.memory(memory);
      s.alpha.in("a-in", new BridgeIn.Config("to-beta", "transcribe", null, null, null),
          (m, reply) -> reply.answer(m.withPayload(json("{\"ok\": true}"))));
      StandInNode<?> large = s.beta.call("b-large",
          new BridgeCall.Config("to-alpha", "transcribe", null, null, Duration.ofSeconds(3)));
      StandInNode<?> small = s.beta.call("b-small",
          new BridgeCall.Config("to-alpha", "transcribe", null, null, Duration.ofSeconds(20)));
      // short busy waits, and a window wide enough that the memory is what holds the call back
      UnaryOperator<Side.Settings> quick = t -> new Side.Settings(t.role(), t.address(),
          t.pastedCode(), t.maxMessageBytes(), 64L << 20, t.timing(), Duration.ofMillis(50),
          t.firstBackoff(), t.disk());
      s.alpha.tune(quick);
      s.beta.tune(quick);
      s.pairAndStart();

      large.deliver(large.message(json("{\"n\": 1}")).withAttachment("talk.wav", "audio/wav",
          new byte[6 << 20]));
      await(() -> large.errors().size() == 1, WITHIN, "the large call given up");
      assertThat(memory.refused()).as("refused for want of working memory").isPositive();
      assertThat(s.alpha.arrived()).isEmpty();

      small.send(json("{\"n\": 2}"));
      try {
        await(() -> small.out().size() == 1, WITHIN, "the next call to the name answered");
      } catch (AssertionError e) {
        throw new AssertionError(e.getMessage() + ": its errors "
            + small.errors().stream().map(StandInNode.Out::what).toList() + ", taken by alpha "
            + s.alpha.arrived().size(), e);
      }
      assertThat(small.errors()).isEmpty();
      assertThat(s.alpha.arrived()).hasSize(1);
      assertThat(memory.held()).isZero();
    }
  }
}
