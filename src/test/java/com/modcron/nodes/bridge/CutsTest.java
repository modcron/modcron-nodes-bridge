// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.bridge;

import static com.modcron.nodes.bridge.TwoServers.await;
import static com.modcron.nodes.bridge.TwoServers.json;
import static org.assertj.core.api.Assertions.assertThat;

import com.modcron.bridge.protocol.session.Timing;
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
import java.util.stream.Collectors;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

/**
 * Cuts where only one side notices (a half-open connection), with the reconnect before, at about
 * the same moment as, and after the other side's liveness time-out; and calls both ways through
 * random cuts.
 */
class CutsTest {
  static final Timing FAST = new Timing(Duration.ofMillis(200), Duration.ofMillis(800));
  static final int EVENTS = 600;

  @TempDir Path dir;

  @ParameterizedTest(name = "{0}, reconnect after {1} ms (time-out 800 ms)")
  @CsvSource({
      "CONNECTING_ONLY, 50", "CONNECTING_ONLY, 800", "CONNECTING_ONLY, 2000",
      "LISTENING_ONLY, 50", "LISTENING_ONLY, 800", "LISTENING_ONLY, 2000"})
  void halfOpenCutsLoseNothingAndRepeatNothing(CutProxy.Seen seen, long backoffMs)
      throws Exception {
    try (TwoServers s = new TwoServers(dir)) {
      tune(s, Duration.ofMillis(backoffMs));
      s.alpha.in("a-in", new BridgeIn.Config("to-beta", "orders", null, null), (m, r) -> {});
      s.beta.in("b-in", new BridgeIn.Config("to-alpha", "invoices", null, null), (m, r) -> {});
      StandInNode<?> toAlpha = s.beta.out("b-out", new BridgeOut.Config("to-alpha", "orders",
          null, null));
      StandInNode<?> toBeta = s.alpha.out("a-out", new BridgeOut.Config("to-beta", "invoices",
          null, null));
      s.pairAndStart(true);

      AtomicBoolean done = new AtomicBoolean();
      Thread producer = Thread.ofVirtual().start(() -> {
        for (int i = 0; i < EVENTS; i++) {
          toAlpha.send(json("{\"n\": " + i + "}"));
          toBeta.send(json("{\"n\": " + i + "}"));
          ReliabilityTest.sleep(i % 20 == 19 ? 30 : 0);
        }
      });
      Thread cutter = Thread.ofVirtual().start(() -> {
        for (int cut = 0; cut < 3 && !done.get(); cut++) {
          ReliabilityTest.sleep(300);
          s.proxy.cut(seen);
          ReliabilityTest.sleep(Math.max(1500, 2 * backoffMs));
        }
      });
      try {
        await(() -> s.alpha.arrived().size() >= EVENTS && s.beta.arrived().size() >= EVENTS,
            Duration.ofSeconds(60), "all events both ways");
        // a late repeat would show here
        ReliabilityTest.sleep(1000);
      } finally {
        done.set(true);
        cutter.join();
        producer.join();
      }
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
      s.alpha.in("a-in", new BridgeIn.Config("to-beta", "double", null, null),
          (m, reply) -> reply.answer(m.withPayload(json("{\"n\": " + m.payload().get("n").asInt()
              + ", \"r\": " + 2 * m.payload().get("n").asInt() + "}"))));
      s.beta.in("b-in", new BridgeIn.Config("to-alpha", "triple", null, null),
          (m, reply) -> reply.answer(m.withPayload(json("{\"n\": " + m.payload().get("n").asInt()
              + ", \"r\": " + 3 * m.payload().get("n").asInt() + "}"))));
      StandInNode<?> doubling = s.beta.call("b-call", new BridgeCall.Config("to-alpha", "double",
          "wait", null, Duration.ofSeconds(4)));
      StandInNode<?> tripling = s.alpha.call("a-call", new BridgeCall.Config("to-beta", "triple",
          "wait", null, Duration.ofSeconds(4)));
      s.pairAndStart(true);

      AtomicBoolean done = new AtomicBoolean();
      Random random = new Random(7);
      Thread cutter = Thread.ofVirtual().start(() -> {
        while (!done.get()) {
          ReliabilityTest.sleep(150 + random.nextInt(250));
          s.proxy.cut(List.of(CutProxy.Seen.BOTH, CutProxy.Seen.CONNECTING_ONLY,
              CutProxy.Seen.LISTENING_ONLY).get(random.nextInt(3)));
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
            Duration.ofSeconds(60), "every call answered or failed");
      } finally {
        done.set(true);
        cutter.join();
      }
      ReliabilityTest.sleep(1000);
      check(doubling, s.alpha, calls, 2);
      check(tripling, s.beta, calls, 3);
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
          "no answer within 4 s: .*|taken by .*, but no answer within 4 s");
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
