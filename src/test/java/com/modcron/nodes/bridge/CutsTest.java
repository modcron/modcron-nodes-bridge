// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.bridge;

import static com.modcron.nodes.bridge.TwoServers.await;
import static com.modcron.nodes.bridge.TwoServers.json;
import static org.assertj.core.api.Assertions.assertThat;

import com.modcron.bridge.protocol.session.Timing;
import com.modcron.node.Message;
import com.modcron.nodes.bridge.standin.CutProxy;
import com.modcron.nodes.bridge.standin.StandInNode;
import com.modcron.nodes.bridge.standin.StandInServer;
import java.nio.file.Path;
import java.time.Duration;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.Set;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Collectors;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

/**
 * Cuts where only one side notices (a half-open connection), with the reconnect before, at about
 * the same moment as, and after the other side's liveness time-out; calls both ways through random
 * cuts; damaged and cut-off frames, and a slow writer, each ending the link in words (or holding it
 * back) and losing and repeating nothing.
 */
class CutsTest {
  static final Timing FAST = new Timing(Duration.ofMillis(200), Duration.ofMillis(800));
  static final int EVENTS = 600;
  /** How many more calls the other sides take before the next cut. */
  static final int CALLS_PER_CUT = 40;
  /** Only a ceiling for a loaded machine: a call that no cut touches is answered long before. */
  static final Duration CALL_CEILING = Duration.ofSeconds(30);

  @TempDir Path dir;

  @ParameterizedTest(name = "{0}, reconnect after {1} ms (time-out 800 ms)")
  @CsvSource({
      "CONNECTING_ONLY, 50", "CONNECTING_ONLY, 800", "CONNECTING_ONLY, 2000",
      "LISTENING_ONLY, 50", "LISTENING_ONLY, 800", "LISTENING_ONLY, 2000"})
  void halfOpenCutsLoseNothingAndRepeatNothing(CutProxy.Seen seen, long backoffMs)
      throws Exception {
    try (TwoServers s = new TwoServers(dir)) {
      tune(s, Duration.ofMillis(backoffMs));
      s.alpha.in("a-in", new BridgeIn.Config("to-beta", "orders", null, null, null), (m, r) -> {});
      s.beta.in("b-in", new BridgeIn.Config("to-alpha", "invoices", null, null, null),
          (m, r) -> {});
      StandInNode<?> toAlpha = s.beta.out("b-out", new BridgeOut.Config("to-alpha", "orders",
          null, null));
      StandInNode<?> toBeta = s.alpha.out("a-out", new BridgeOut.Config("to-beta", "invoices",
          null, null));
      s.pairAndStart(true);

      Thread producer = Thread.ofVirtual().start(() -> {
        for (int i = 0; i < EVENTS; i++) {
          toAlpha.send(json("{\"n\": " + i + "}"));
          toBeta.send(json("{\"n\": " + i + "}"));
          // paced over the three cuts
          ReliabilityTest.sleep(10);
        }
      });
      long gap = Math.max(1200, 2 * backoffMs);
      Thread cutter = Thread.ofVirtual().start(() -> {
        for (int cut = 0; cut < 3; cut++) {
          ReliabilityTest.sleep(cut == 0 ? 300 : gap);
          s.proxy.cut(seen);
        }
      });
      cutter.join();
      producer.join();
      await(() -> s.alpha.arrived().size() >= EVENTS && s.beta.arrived().size() >= EVENTS,
          Duration.ofSeconds(60), "all events both ways");
      // a late repeat would show here
      ReliabilityTest.sleep(1000);
      assertThat(BridgeTest.numbers(s.alpha.arrived())).isEqualTo(BridgeTest.range(EVENTS));
      assertThat(BridgeTest.numbers(s.beta.arrived())).isEqualTo(BridgeTest.range(EVENTS));
      await(() -> toAlpha.inboxSize() == 0 && toBeta.inboxSize() == 0, Duration.ofSeconds(20),
          "inboxes empty");
      if (seen == CutProxy.Seen.CONNECTING_ONLY && backoffMs < 800) {
        // the reconnect came before alpha's time-out: the half-open session was replaced
        assertThat(s.alpha.logLines()).anyMatch(l -> l.contains("replaced the one before"));
      }
    }
  }

  @Test
  void callsBothWaysThroughRandomCutsAreAnsweredOrFailInWordsNeverTwice() throws Exception {
    int calls = 400;
    try (TwoServers s = new TwoServers(dir)) {
      tune(s, Duration.ofMillis(100));
      s.alpha.in("a-in", new BridgeIn.Config("to-beta", "double", null, null, null),
          (m, reply) -> reply.answer(m.withPayload(json("{\"n\": " + m.payload().get("n").asInt()
              + ", \"r\": " + 2 * m.payload().get("n").asInt() + "}"))));
      s.beta.in("b-in", new BridgeIn.Config("to-alpha", "triple", null, null, null),
          (m, reply) -> reply.answer(m.withPayload(json("{\"n\": " + m.payload().get("n").asInt()
              + ", \"r\": " + 3 * m.payload().get("n").asInt() + "}"))));
      StandInNode<?> doubling = s.beta.call("b-call", new BridgeCall.Config("to-alpha", "double",
          "wait", null, CALL_CEILING));
      StandInNode<?> tripling = s.alpha.call("a-call", new BridgeCall.Config("to-beta", "triple",
          "wait", null, CALL_CEILING));
      s.pairAndStart(true);

      AtomicBoolean done = new AtomicBoolean();
      AtomicInteger cuts = new AtomicInteger();
      Random random = new Random(7);
      Thread cutter = Thread.ofVirtual().start(() -> {
        int next = CALLS_PER_CUT;
        while (!done.get()) {
          // counted, not timed: a cut only after calls got through since the one before, so a
          // slow machine is never cut faster than it can connect
          if (s.alpha.arrived().size() + s.beta.arrived().size() < next) {
            ReliabilityTest.sleep(10);
            continue;
          }
          ReliabilityTest.sleep(random.nextInt(50));
          s.proxy.cut(List.of(CutProxy.Seen.BOTH, CutProxy.Seen.CONNECTING_ONLY,
              CutProxy.Seen.LISTENING_ONLY).get(random.nextInt(3)));
          cuts.incrementAndGet();
          next = s.alpha.arrived().size() + s.beta.arrived().size() + CALLS_PER_CUT;
        }
      });
      try {
        for (int i = 0; i < calls; i++) {
          doubling.send(json("{\"n\": " + i + "}"));
          tripling.send(json("{\"n\": " + i + "}"));
          ReliabilityTest.sleep(5);
        }
        await(() -> doubling.out().size() + doubling.errors().size() >= calls
            && tripling.out().size() + tripling.errors().size() >= calls,
            CALL_CEILING.multipliedBy(4), "every call answered or failed");
      } finally {
        done.set(true);
        cutter.join();
      }
      ReliabilityTest.sleep(1000);
      assertThat(cuts.get()).as("cut while calls ran").isGreaterThanOrEqualTo(5);
      check(doubling, s.alpha, calls, 2);
      check(tripling, s.beta, calls, 3);
    }
  }

  @ParameterizedTest(name = "{0} towards the listening side: {1}")
  @CsvSource({"DAMAGE, true", "DAMAGE, false", "CUT_OFF, true", "CUT_OFF, false"})
  void damagedOrCutOffFramesEndTheLinkInWordsAndLoseNothing(CutProxy.Fault fault,
      boolean towardsListening) throws Exception {
    int events = 300;
    try (TwoServers s = new TwoServers(dir)) {
      tune(s, Duration.ofMillis(50));
      s.alpha.in("a-in", new BridgeIn.Config("to-beta", "orders", null, null, null), (m, r) -> {});
      s.beta.in("b-in", new BridgeIn.Config("to-alpha", "invoices", null, null, null),
          (m, r) -> {});
      s.alpha.status("a-status", new BridgeStatus.Config("to-beta"));
      s.beta.status("b-status", new BridgeStatus.Config("to-alpha"));
      StandInNode<?> toAlpha = s.beta.out("b-out", new BridgeOut.Config("to-alpha", "orders",
          null, null));
      StandInNode<?> toBeta = s.alpha.out("a-out", new BridgeOut.Config("to-beta", "invoices",
          null, null));
      s.pairAndStart(true);

      Thread producer = Thread.ofVirtual().start(() -> {
        for (int i = 0; i < events; i++) {
          toAlpha.send(json("{\"n\": " + i + "}"));
          toBeta.send(json("{\"n\": " + i + "}"));
          ReliabilityTest.sleep(10);
        }
      });
      Thread faulter = Thread.ofVirtual().start(() -> {
        for (int f = 0; f < 3; f++) {
          ReliabilityTest.sleep(f == 0 ? 300 : 1000);
          s.proxy.next(fault, towardsListening);
        }
      });
      faulter.join();
      producer.join();
      await(() -> s.alpha.arrived().size() >= events && s.beta.arrived().size() >= events,
          Duration.ofSeconds(60), "all events both ways");
      ReliabilityTest.sleep(1000);
      assertThat(BridgeTest.numbers(s.alpha.arrived())).isEqualTo(BridgeTest.range(events));
      assertThat(BridgeTest.numbers(s.beta.arrived())).isEqualTo(BridgeTest.range(events));
      List<Message> downs = java.util.stream.Stream.concat(s.alpha.statuses().stream(),
              s.beta.statuses().stream()).map(StandInServer.Arrived::message)
          .filter(m -> BridgeTest.state(m).equals("down")).toList();
      assertThat(downs).as("the link ended").isNotEmpty();
      assertThat(downs).as("in words").allMatch(m -> !m.payload().path("reason").asString("")
          .isBlank());
      await(() -> s.beta.statusText("to-alpha").startsWith("Up"), Duration.ofSeconds(10),
          "up again");
    }
  }

  @ParameterizedTest(name = "a slow writer towards the listening side: {0}")
  @CsvSource({"true", "false"})
  void aSlowWriterHoldsTheLinkBackAndLosesNothing(boolean towardsListening) throws Exception {
    int events = 200;
    try (TwoServers s = new TwoServers(dir)) {
      tune(s, Duration.ofMillis(50));
      s.alpha.in("a-in", new BridgeIn.Config("to-beta", "orders", null, null, null), (m, r) -> {});
      s.beta.status("b-status", new BridgeStatus.Config("to-alpha"));
      StandInNode<?> toAlpha = s.beta.out("b-out", new BridgeOut.Config("to-alpha", "orders",
          null, null));
      s.pairAndStart(true);
      s.proxy.trickle(towardsListening, Duration.ofSeconds(3));
      for (int i = 0; i < events; i++) {
        toAlpha.send(json("{\"n\": " + i + "}"));
        ReliabilityTest.sleep(10);
      }
      await(() -> s.alpha.arrived().size() >= events, Duration.ofSeconds(60), "all events");
      ReliabilityTest.sleep(1000);
      assertThat(BridgeTest.numbers(s.alpha.arrived())).isEqualTo(BridgeTest.range(events));
      // held back, or ended by the liveness check and resumed: any end is in words
      assertThat(s.beta.statuses()).map(StandInServer.Arrived::message)
          .filteredOn(m -> BridgeTest.state(m).equals("down"))
          .allMatch(m -> !m.payload().path("reason").asString("").isBlank());
      await(() -> s.beta.statusText("to-alpha").startsWith("Up"), Duration.ofSeconds(10),
          "up again");
    }
  }

  private static void check(StandInNode<?> caller, StandInServer callee, int calls, int factor) {
    Set<Integer> answered = new HashSet<>();
    for (StandInNode.Out out : caller.out()) {
      int n = out.message().payload().get("n").asInt();
      assertThat(out.message().payload().get("r").asInt()).isEqualTo(factor * n);
      assertThat(answered.add(n)).as("answered once: " + n).isTrue();
    }
    Set<Integer> failed = new HashSet<>();
    for (StandInNode.Out error : caller.errors()) {
      int n = error.message().payload().get("n").asInt();
      assertThat(error.what()).as("in words").matches(
          "no answer within 30 s: .*|taken by .*, but no answer within 30 s \\(is Bridge In's reply"
              + " connected\\?\\)");
      assertThat(failed.add(n) && !answered.contains(n)).as("one outcome: " + n).isTrue();
    }
    assertThat(answered.size() + failed.size()).isEqualTo(calls);
    Map<Integer, Long> taken = callee.arrived().stream().collect(Collectors.groupingBy(
        a -> a.message().payload().get("n").asInt(), Collectors.counting()));
    assertThat(taken.values()).as("no call taken twice").allMatch(c -> c == 1);
    assertThat(taken.keySet()).containsAll(answered);
    assertThat(answered.size()).as("most calls answered").isGreaterThan(calls / 2);
  }

  private static void tune(TwoServers s, Duration backoff) {
    s.alpha.tune(t -> t.times(FAST, Duration.ofMillis(50), backoff));
    s.beta.tune(t -> t.times(FAST, Duration.ofMillis(50), backoff));
  }
}
