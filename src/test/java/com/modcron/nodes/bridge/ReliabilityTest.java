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
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.locks.ReentrantReadWriteLock;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * Two servers bridged through a proxy that cuts the connection at random, in every way (both ends
 * see it, or only one), while each server is also restarted once mid-run: none lost, none twice,
 * order per name kept, both ways. The number of messages per name is the system property {@code
 * bridge.messages} (2,500 by default; the proof is 25,000, 100,000 in all).
 */
class ReliabilityTest {
  static final Timing FAST = new Timing(Duration.ofMillis(200), Duration.ofMillis(800));
  static final int PER_NAME = Integer.getInteger("bridge.messages", 2_500);
  static final long SEED = Long.getLong("bridge.seed", 42L);

  @TempDir Path dir;

  @Test
  void eventsSurviveRandomCutsOfEveryKindAndARestartOfEachServer() throws Exception {
    try (TwoServers s = new TwoServers(dir)) {
      s.alpha.tune(t -> t.times(FAST, Duration.ofMillis(50), Duration.ofMillis(100)));
      s.beta.tune(t -> t.times(FAST, Duration.ofMillis(50), Duration.ofMillis(100)));
      Map<String, StandInNode<?>> outs = new LinkedHashMap<>();
      for (String name : List.of("orders", "stock")) {
        s.alpha.in("in-" + name, new BridgeIn.Config("to-beta", name, null, null, null),
            (m, r) -> {});
        outs.put(name, s.beta.out("out-" + name,
            new BridgeOut.Config("to-alpha", name, null, null)));
      }
      for (String name : List.of("invoices", "refunds")) {
        s.beta.in("in-" + name, new BridgeIn.Config("to-alpha", name, null, null, null),
            (m, r) -> {});
        outs.put(name, s.alpha.out("out-" + name,
            new BridgeOut.Config("to-beta", name, null, null)));
      }
      s.pairAndStart(true);

      ReentrantReadWriteLock restarting = new ReentrantReadWriteLock();
      List<Thread> producers = new ArrayList<>();
      for (Map.Entry<String, StandInNode<?>> e : outs.entrySet()) {
        producers.add(Thread.ofVirtual().start(() -> {
          for (int i = 0; i < PER_NAME; i++) {
            restarting.readLock().lock();
            try {
              e.getValue().send(json("{\"name\": \"" + e.getKey() + "\", \"n\": " + i + "}"));
            } finally {
              restarting.readLock().unlock();
            }
            // paced, so the cuts and restarts fall in the middle of the traffic
            if (i % 10 == 9) {
              sleep(10);
            }
          }
        }));
      }

      int total = 4 * PER_NAME;
      AtomicBoolean done = new AtomicBoolean();
      Random random = new Random(SEED);
      List<String> chaos = new ArrayList<>();
      Thread chaosThread = Thread.ofVirtual().start(() -> {
        boolean betaRestarted = false;
        boolean alphaRestarted = false;
        while (!done.get()) {
          sleep(100 + random.nextInt(300));
          int arrived = s.alpha.arrived().size() + s.beta.arrived().size();
          try {
            if (!betaRestarted && arrived > total / 3) {
              betaRestarted = true;
              chaos.add("restart beta");
              restart(s.beta, restarting);
            } else if (!alphaRestarted && arrived > 2 * total / 3) {
              alphaRestarted = true;
              chaos.add("restart alpha");
              restart(s.alpha, restarting);
            } else {
              CutProxy.Seen seen = List.of(CutProxy.Seen.BOTH, CutProxy.Seen.CONNECTING_ONLY,
                  CutProxy.Seen.LISTENING_ONLY).get(random.nextInt(3));
              chaos.add("cut " + seen);
              s.proxy.cut(seen);
            }
          } catch (Exception ex) {
            chaos.add("failed: " + ex);
          }
        }
      });
      try {
        await(() -> s.alpha.arrived().size() + s.beta.arrived().size() >= total,
            Duration.ofMinutes(10), "all " + total + " messages");
        // a late repeat would show here
        sleep(1000);
      } finally {
        done.set(true);
        chaosThread.join();
        for (Thread p : producers) {
          p.join();
        }
      }
      assertThat(chaos).contains("restart alpha", "restart beta").doesNotContain("failed");
      assertThat(chaos.stream().filter(c -> c.startsWith("cut")).distinct().count()).isEqualTo(3);
      for (String name : List.of("orders", "stock")) {
        assertThat(numbers(s.alpha, name)).as(name).isEqualTo(BridgeTest.range(PER_NAME));
      }
      for (String name : List.of("invoices", "refunds")) {
        assertThat(numbers(s.beta, name)).as(name).isEqualTo(BridgeTest.range(PER_NAME));
      }
      await(() -> outs.values().stream().allMatch(n -> n.inboxSize() == 0),
          Duration.ofSeconds(30), "every inbox empty once acknowledged");
      for (StandInNode<?> out : outs.values()) {
        assertThat(out.errors()).isEmpty();
      }
    }
  }

  static void restart(StandInServer server, ReentrantReadWriteLock lock) throws Exception {
    lock.writeLock().lock();
    try {
      server.stop();
      server.start();
    } finally {
      lock.writeLock().unlock();
    }
  }

  static List<Integer> numbers(StandInServer server, String name) {
    return server.arrived().stream()
        .filter(a -> a.message().payload().get("name").asString().equals(name))
        .map(a -> a.message().payload().get("n").asInt()).toList();
  }

  static void sleep(long millis) {
    try {
      Thread.sleep(millis);
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
    }
  }
}
