// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.bridge;

import static com.modcron.nodes.bridge.TwoServers.await;
import static com.modcron.nodes.bridge.TwoServers.json;
import static org.assertj.core.api.Assertions.assertThat;

import com.modcron.nodes.bridge.side.Side;
import com.modcron.nodes.bridge.standin.FailingOnceAttachment;
import com.modcron.nodes.bridge.standin.StandInMessage;
import com.modcron.nodes.bridge.standin.StandInNode;
import java.nio.file.Path;
import java.time.Duration;
import java.util.Map;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** The other side offline, under each "when the other side is offline" choice. */
class OfflineTest {
  @TempDir Path dir;

  @Test
  void waitDropAndErrorForBridgeOut() throws Exception {
    try (TwoServers s = new TwoServers(dir)) {
      s.alpha.in("a-in", new BridgeIn.Config("to-beta", "orders", null, null, null), (m, r) -> {});
      StandInNode<?> waiting = s.beta.out("wait", new BridgeOut.Config("to-alpha", "orders",
          "wait", null));
      StandInNode<?> dropping = s.beta.out("drop", new BridgeOut.Config("to-alpha", "orders",
          "drop", null));
      StandInNode<?> failing = s.beta.out("error", new BridgeOut.Config("to-alpha", "orders",
          "error", null));
      s.pairAndStart();
      s.alpha.stop();
      await(() -> !TwoServers.side(s.beta, "to-alpha").isUp(), Duration.ofSeconds(5),
          "beta sees alpha gone");

      for (int i = 0; i < 10; i++) {
        waiting.send(json("{\"n\": " + i + "}"));
      }
      for (int i = 0; i < 5; i++) {
        dropping.send(json("{\"n\": " + (100 + i) + "}"));
      }
      for (int i = 0; i < 3; i++) {
        failing.send(json("{\"n\": " + (200 + i) + "}"));
      }
      await(() -> waiting.inboxSize() == 10 && dropping.inboxSize() == 0
          && failing.errors().size() == 3, Duration.ofSeconds(5), "each choice applied");
      assertThat(failing.errors()).allMatch(e -> e.what().equals("Bridge pairing 'to-alpha': the other side (alpha) is offline"));
      // the node hands its inbox to the pairing one by one on its own thread: counted a little later
      Side side = TwoServers.side(s.beta, "to-alpha");
      await(() -> Long.valueOf(5).equals(side.counts().get("dropped"))
          && Long.valueOf(10).equals(side.counts().get("waiting"))
          && Long.valueOf(3).equals(side.counts().get("failed")), Duration.ofSeconds(5),
          "counted: dropped 5, waiting 10, failed 3");
      await(() -> String.valueOf(s.beta.nodeLine("wait")).matches("alpha offline for .*, 10 waiting.*"),
          Duration.ofSeconds(5), "the node's line");

      s.alpha.start();
      await(() -> s.alpha.arrived().size() == 10, Duration.ofSeconds(15), "the waiting ten");
      assertThat(BridgeTest.numbers(s.alpha.arrived())).isEqualTo(BridgeTest.range(10));
      await(() -> waiting.inboxSize() == 0, Duration.ofSeconds(5), "acknowledged");
      assertThat(waiting.errors()).isEmpty();
    }
  }

  @Test
  void bridgeCallErrorsByDefaultAndCanWaitWithinItsTimeLimit() throws Exception {
    try (TwoServers s = new TwoServers(dir)) {
      s.alpha.in("a-in", new BridgeIn.Config("to-beta", "echo", null, null, null),
          (m, reply) -> reply.answer(m));
      StandInNode<?> byDefault = s.beta.call("default", new BridgeCall.Config("to-alpha", "echo",
          null, null, Duration.ofSeconds(30)));
      StandInNode<?> waits = s.beta.call("wait", new BridgeCall.Config("to-alpha", "echo",
          "wait", null, Duration.ofSeconds(30)));
      StandInNode<?> short_ = s.beta.call("short", new BridgeCall.Config("to-alpha", "echo",
          "wait", null, Duration.ofMillis(500)));
      s.pairAndStart();
      s.alpha.stop();
      await(() -> !TwoServers.side(s.beta, "to-alpha").isUp(), Duration.ofSeconds(5),
          "beta sees alpha gone");

      byDefault.send(json("{\"n\": 1}"));
      waits.send(json("{\"n\": 2}"));
      short_.send(json("{\"n\": 3}"));
      await(() -> byDefault.errors().size() == 1 && short_.errors().size() == 1,
          Duration.ofSeconds(5), "the default's error and the short wait's time-out");
      assertThat(byDefault.errors().getFirst().what()).isEqualTo("Bridge pairing 'to-alpha': the other side (alpha) is offline");
      assertThat(short_.errors().getFirst().what())
          .isEqualTo("no answer within 500 ms: not sent (alpha offline), withdrawn");

      s.alpha.start();
      await(() -> waits.out().size() == 1, Duration.ofSeconds(15), "the waiting call answered");
      assertThat(waits.out().getFirst().message().payload().get("n").asInt()).isEqualTo(2);
      assertThat(s.alpha.arrived()).hasSize(1);
    }
  }

  @Test
  void theSendingServerRestartedWithMessagesWaitingAndItsPairingStartingLateSendsThemAll()
      throws Exception {
    try (TwoServers s = new TwoServers(dir)) {
      s.alpha.in("a-in", new BridgeIn.Config("to-beta", "orders", null, null, null), (m, r) -> {});
      StandInNode<?> waiting = s.beta.out("wait", new BridgeOut.Config("to-alpha", "orders",
          "wait", null));
      s.pairAndStart();
      s.alpha.stop();
      await(() -> !TwoServers.side(s.beta, "to-alpha").isUp(), Duration.ofSeconds(5),
          "beta sees alpha gone");
      for (int i = 0; i < 5; i++) {
        waiting.send(json("{\"n\": " + i + "}"));
      }
      await(() -> waiting.inboxSize() == 5, Duration.ofSeconds(5), "five waiting");
      s.beta.stop();
      s.alpha.start();
      // as the engine may: the node is offered its saved messages before its pairing runs
      s.beta.start(Duration.ofMillis(500));
      await(() -> s.alpha.arrived().size() >= 5, Duration.ofSeconds(15), "all five");
      ReliabilityTest.sleep(1000);
      assertThat(BridgeTest.numbers(s.alpha.arrived())).isEqualTo(BridgeTest.range(5));
      await(() -> s.beta.node("wait").inboxSize() == 0, Duration.ofSeconds(5), "acknowledged");
    }
  }

  @Test
  void outcomesWhoseNudgeWasRefusedAreTakenByTheNextTick() throws Exception {
    try (TwoServers s = new TwoServers(dir)) {
      s.alpha.in("a-in", new BridgeIn.Config("to-beta", "orders", null, null, null), (m, r) -> {});
      StandInNode<?> out = s.beta.out("b-out", new BridgeOut.Config("to-alpha", "orders",
          "wait", null));
      s.pairAndStart();
      // every nudge refused, as offerAgain returns false while a nudged message still waits
      s.beta.refuseNudges(true);
      for (int i = 0; i < 5; i++) {
        out.send(json("{\"n\": " + i + "}"));
      }
      await(() -> s.alpha.arrived().size() == 5, Duration.ofSeconds(10), "all five across");
      ReliabilityTest.sleep(1500);
      // at least the last waits: its outcome is known, but only a nudge has it taken
      assertThat(out.inboxSize()).as("acknowledged, but the nudges were refused").isPositive();
      s.beta.refuseNudges(false);
      // nothing else happens on the pairing now: only the tick can nudge again
      await(() -> out.inboxSize() == 0, Duration.ofSeconds(5), "taken after the next tick");
      assertThat(BridgeTest.numbers(s.alpha.arrived())).isEqualTo(BridgeTest.range(5));
    }
  }

  @Test
  void aSweptMessageThatCannotBeGivenNowWaitsAndGoesLater() throws Exception {
    try (TwoServers s = new TwoServers(dir)) {
      s.alpha.in("a-in", new BridgeIn.Config("to-beta", "orders", null, null, null), (m, r) -> {});
      StandInNode<?> out = s.beta.out("b-out", new BridgeOut.Config("to-alpha", "orders",
          "wait", null));
      s.pairAndStart();
      // the pairing stops: what the node is offered meanwhile is handed back, unseen by it
      s.beta.stopPairing("to-alpha");
      out.send(json("{\"n\": 0}"));
      out.send(json("{\"n\": 1}"));
      FailingOnceAttachment failing = new FailingOnceAttachment("f.bin", new byte[] {1, 2, 3});
      StandInMessage m = (StandInMessage) out.message(json("{\"n\": 2}"));
      out.deliver(new StandInMessage(m.id(), m.parentId(), m.traceId(), m.payload(), m.tags(),
          m.priority(), Map.of("f.bin", failing), m.error(), m.history(), m.arrivedAt(),
          m.arrivalSeq()));
      await(() -> s.beta.node("b-out").alarm() != null, Duration.ofSeconds(5), "handed back");
      ReliabilityTest.sleep(300);
      // back: a nudge offers #0; the sweep gives #1, and #2 fails to be given once
      s.beta.startPairing("to-alpha");
      await(() -> s.alpha.arrived().size() >= 3, Duration.ofSeconds(15), "all three");
      ReliabilityTest.sleep(1000);
      assertThat(failing.failed()).as("the give failed once").isTrue();
      assertThat(BridgeTest.numbers(s.alpha.arrived())).containsExactlyInAnyOrder(0, 1, 2);
      assertThat(out.errors()).isEmpty();
      assertThat(s.beta.logLines()).anyMatch(l -> l.contains("could not be given to the pairing"));
      await(() -> out.inboxSize() == 0, Duration.ofSeconds(5), "acknowledged");
    }
  }

  @Test
  void theOtherSideNeverConnectedIsCalledTheOtherSideOnce() throws Exception {
    try (TwoServers s = new TwoServers(dir)) {
      s.alpha.pairing("to-beta", TwoServers.listening("beta", null));
      s.alpha.start();
      s.alpha.redeployPairing("to-beta", TwoServers.listening("beta", s.alpha.address("beta")));
      String code = s.alpha.side("to-beta").makeCode().text();
      s.alpha.stop(); // gone before beta ever connects: beta never hears its name
      s.beta.pairing("to-alpha", TwoServers.connecting(code));
      StandInNode<?> failing = s.beta.out("error", new BridgeOut.Config("to-alpha", "orders",
          "error", null));
      StandInNode<?> short_ = s.beta.call("short", new BridgeCall.Config("to-alpha", "echo",
          "wait", null, Duration.ofMillis(500)));
      s.beta.start();

      failing.send(json("{\"n\": 1}"));
      short_.send(json("{\"n\": 2}"));
      await(() -> failing.errors().size() == 1 && short_.errors().size() == 1,
          Duration.ofSeconds(5), "the error and the time-out");
      assertThat(failing.errors().getFirst().what())
          .isEqualTo("Bridge pairing 'to-alpha': the other side is offline");
      assertThat(short_.errors().getFirst().what())
          .isEqualTo("no answer within 500 ms: not sent (the other side is offline), withdrawn");
    }
  }
}
