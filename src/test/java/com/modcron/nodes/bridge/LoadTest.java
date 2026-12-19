// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.bridge;

import static com.modcron.nodes.bridge.TwoServers.await;
import static com.modcron.nodes.bridge.TwoServers.json;
import static org.assertj.core.api.Assertions.assertThat;

import com.modcron.node.Attachment;
import com.modcron.node.Message;
import com.modcron.nodes.bridge.standin.BoundedMemory;
import com.modcron.nodes.bridge.side.Side;
import com.modcron.nodes.bridge.standin.StandInNode;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.time.Duration;
import java.util.HexFormat;
import java.util.Random;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** Large attachments, a message too large, a slow receiver and a switched-off Bridge In. */
class LoadTest {
  @TempDir Path dir;

  @Test
  void a16MibAttachmentCrossesWholeAndAnAnswerCarriesOneBack() throws Exception {
    try (TwoServers s = new TwoServers(dir)) {
      s.alpha.in("a-in", new BridgeIn.Config("to-beta", "files", null, null, null),
          (m, reply) -> reply.answer(m.withPayload(json("{\"got\": "
              + m.attachments().get("data.bin").size() + "}")).withoutAttachment("data.bin")
              .withAttachment("receipt.txt", "text/plain", "thanks".getBytes(
                  java.nio.charset.StandardCharsets.UTF_8))));
      StandInNode<?> call = s.beta.call("b-call", new BridgeCall.Config("to-alpha", "files",
          null, null, Duration.ofSeconds(60)));
      s.pairAndStart();

      byte[] data = new byte[16 << 20];
      new Random(3).nextBytes(data);
      call.deliver(call.message(json("{\"name\": \"data.bin\"}")).withAttachment("data.bin", "application/octet-stream", data));
      await(() -> call.out().size() == 1 || !call.errors().isEmpty(), Duration.ofSeconds(60),
          "the answer");
      assertThat(call.errors()).isEmpty();
      Attachment arrived = s.alpha.arrived().getFirst().message().attachments().get("data.bin");
      assertThat(sha256(arrived.copyBytes())).isEqualTo(sha256(data));
      Message answer = call.out().getFirst().message();
      assertThat(answer.payload().get("got").asLong()).isEqualTo(data.length);
      assertThat(new String(answer.attachments().get("receipt.txt").copyBytes(),
          java.nio.charset.StandardCharsets.UTF_8)).isEqualTo("thanks");
    }
  }

  @Test
  void aMessageLargerThanTheOtherSideTakesIsAnErrorInWords() throws Exception {
    try (TwoServers s = new TwoServers(dir)) {
      s.alpha.in("a-in", new BridgeIn.Config("to-beta", "files", null, null, null), (m, r) -> {});
      StandInNode<?> out = s.beta.out("b-out", new BridgeOut.Config("to-alpha", "files", null,
          null));
      s.pairAndStart();
      int before = s.alpha.accepted();
      s.alpha.redeployPairing("to-beta", new BridgePairing(com.modcron.node.ServiceRole.LISTEN, null,
          "/beta", s.alpha.address("beta"), null, null, 1, 4));
      // up again on a connection alpha took after the redeploy: its hello says the new limit (the
      // connection before it said none, and is up until it is seen closed)
      await(() -> s.alpha.accepted() > before && TwoServers.up(s.beta, "to-alpha")
          && TwoServers.side(s.beta, "to-alpha").lastOffers() != null, Duration.ofSeconds(20),
          "up again, alpha taking at most 1 MiB");
      out.deliver(out.message(json("{}")).withAttachment("big.bin", "application/octet-stream",
          new byte[2 << 20]));
      await(() -> out.errors().size() == 1, Duration.ofSeconds(10), "the error");
      assertThat(out.errors().getFirst().what()).isEqualTo("too large: 2 MB; alpha takes at most"
          + " 1 MB. To send it, raise the largest message in alpha's pairing.");
      assertThat(s.alpha.arrived()).isEmpty();
    }
  }

  @Test
  void aPayloadOverTheJsonLimitIsRefusedInWordsBeforeItIsSent() throws Exception {
    try (TwoServers s = new TwoServers(dir)) {
      s.alpha.in("a-in", new BridgeIn.Config("to-beta", "files", null, null, null), (m, r) -> {});
      StandInNode<?> out = s.beta.out("b-out", new BridgeOut.Config("to-alpha", "files", null,
          null));
      s.pairAndStart();
      String big = "x".repeat((16 << 20) + 1);
      out.send(TwoServers.JSON.createObjectNode().put("text", big));
      await(() -> out.errors().size() == 1, Duration.ofSeconds(20), "the error");
      assertThat(out.errors().getFirst().what()).startsWith("too large: the message is")
          .endsWith("put large data in an attachment");
      assertThat(TwoServers.up(s.beta, "to-alpha")).as("the link stays up").isTrue();
    }
  }

  @Test
  void aSlowReceiverAndASwitchedOffBridgeInHoldMessagesBackInOrder() throws Exception {
    try (TwoServers s = new TwoServers(dir)) {
      s.alpha.in("a-in", new BridgeIn.Config("to-beta", "orders", null, null, null), (m, r) -> {});
      StandInNode<?> out = s.beta.out("b-out", new BridgeOut.Config("to-alpha", "orders", null,
          null));
      s.pairAndStart();
      s.alpha.busy(name -> true);
      for (int i = 0; i < 50; i++) {
        out.send(json("{\"n\": " + i + "}"));
      }
      ReliabilityTest.sleep(1500);
      assertThat(s.alpha.arrived()).isEmpty();
      s.alpha.busy(name -> false);
      await(() -> s.alpha.arrived().size() == 50, Duration.ofSeconds(40), "the first fifty");

      s.alpha.disable("a-in", true);
      for (int i = 50; i < 100; i++) {
        out.send(json("{\"n\": " + i + "}"));
      }
      ReliabilityTest.sleep(1500);
      assertThat(s.alpha.arrived()).hasSize(50);
      assertThat(out.inboxSize()).isEqualTo(50);
      s.alpha.disable("a-in", false);
      await(() -> s.alpha.arrived().size() == 100, Duration.ofSeconds(40), "the second fifty");
      assertThat(BridgeTest.numbers(s.alpha.arrived())).isEqualTo(BridgeTest.range(100));
      assertThat(out.errors()).isEmpty();
    }
  }

  /**
   * A later message whose arrival is looked at while an earlier one to the same name is being
   * refused (busy) waits behind it, whichever thread gets there first: here the second message
   * looks for its taker, the first is refused meanwhile and its worker ends, and only then does
   * the second go on, the order a slow machine gave by chance (54 to 77 handed on before 50).
   */
  @Test
  void aLaterMessageLookedAtWhileAnEarlierIsRefusedWaitsBehindIt() throws Exception {
    try (TwoServers s = new TwoServers(dir)) {
      s.alpha.in("a-in", new BridgeIn.Config("to-beta", "orders", null, null, null), (m, r) -> {});
      StandInNode<?> out = s.beta.out("b-out", new BridgeOut.Config("to-alpha", "orders", null,
          null));
      s.pairAndStart();
      CountDownLatch secondLooking = new CountDownLatch(1);
      CountDownLatch firstRefusing = new CountDownLatch(1);
      AtomicReference<Thread> refuser = new AtomicReference<>();
      AtomicBoolean refusedOnce = new AtomicBoolean();
      AtomicInteger looked = new AtomicInteger();
      AtomicBoolean interleaved = new AtomicBoolean();
      s.alpha.onTakers(() -> {
        // only a message's arrival (not its worker, not the offers), and only the second's
        if (!lookedAtOnArrival() || looked.incrementAndGet() != 2) {
          return;
        }
        secondLooking.countDown();
        try {
          if (firstRefusing.await(10, TimeUnit.SECONDS)) {
            Thread worker = refuser.get();
            worker.join(Duration.ofSeconds(10)); // refused, held, and its worker ended
            interleaved.set(!worker.isAlive());
          }
        } catch (InterruptedException e) {
          Thread.currentThread().interrupt();
        }
      });
      s.alpha.busy(name -> {
        if (!refusedOnce.compareAndSet(false, true)) {
          return false;
        }
        refuser.set(Thread.currentThread());
        try {
          var _ = secondLooking.await(10, TimeUnit.SECONDS);
        } catch (InterruptedException e) {
          Thread.currentThread().interrupt();
        }
        firstRefusing.countDown();
        return true;
      });
      out.send(json("{\"n\": 0}"));
      out.send(json("{\"n\": 1}"));
      await(() -> s.alpha.arrived().size() == 2, Duration.ofSeconds(30), "both");
      assertThat(interleaved).as("the second looked at while the first was refused").isTrue();
      ReliabilityTest.sleep(500);
      assertThat(BridgeTest.numbers(s.alpha.arrived())).isEqualTo(BridgeTest.range(2));
      assertThat(out.errors()).isEmpty();
    }
  }

  private static boolean lookedAtOnArrival() {
    return StackWalker.getInstance().walk(frames -> frames.anyMatch(f ->
        f.getClassName().equals("com.modcron.nodes.bridge.side.Intake")
            && f.getMethodName().equals("complete")));
  }

  @Test
  void attachmentsWaitForWorkingMemoryAndGiveItBack() throws Exception {
    try (TwoServers s = new TwoServers(dir)) {
      BoundedMemory memory = new BoundedMemory(20L << 20);
      s.alpha.memory(memory);
      // the flow keeps each message a moment: its attachment is counted meanwhile
      s.alpha.in("a-in", new BridgeIn.Config("to-beta", "files", null, null, null),
          (m, r) -> Thread.sleep(300));
      StandInNode<?> out = s.beta.out("b-out", new BridgeOut.Config("to-alpha", "files", null,
          null));
      // a window wide enough for all three at once, so the memory is what holds them back
      java.util.function.UnaryOperator<Side.Settings> wide = t -> t.window(64L << 20)
          .times(t.timing(), Duration.ofMillis(50), t.firstBackoff());
      s.alpha.tune(wide);
      s.beta.tune(wide);
      s.pairAndStart();
      for (int i = 0; i < 3; i++) {
        out.deliver(out.message(json("{\"n\": " + i + "}")).withAttachment("f.bin",
            "application/octet-stream", new byte[12 << 20]));
      }
      await(() -> s.alpha.arrived().size() == 3, Duration.ofSeconds(60), "all three");
      assertThat(BridgeTest.numbers(s.alpha.arrived())).isEqualTo(BridgeTest.range(3));
      // given back just after the last one is handed on, on the thread that handed it on
      await(() -> memory.held() == 0, Duration.ofSeconds(5), "the memory given back");
      assertThat(memory.refused()).as("held back for want of memory").isPositive();
      assertThat(out.errors()).isEmpty();
    }
  }

  static String sha256(byte[] bytes) throws Exception {
    return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(bytes));
  }
}
