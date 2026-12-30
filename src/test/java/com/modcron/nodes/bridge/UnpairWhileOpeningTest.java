// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.bridge;

import static com.modcron.nodes.bridge.TwoServers.await;
import static org.assertj.core.api.Assertions.assertThat;

import com.modcron.bridge.protocol.session.Timing;
import com.modcron.nodes.bridge.standin.CutProxy;
import com.modcron.nodes.bridge.standin.StandInServer;
import java.nio.file.Path;
import java.time.Duration;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** An Unpair made after a connection's key was checked and around the moment it opens. */
class UnpairWhileOpeningTest {
  private static final Timing FAST = new Timing(Duration.ofMillis(200), Duration.ofMillis(800));

  @TempDir Path dir;

  @Test
  void anUnpairBetweenTheKeyCheckAndTheOpeningTellsTheOtherSideAndNobodyHearsUp()
      throws Exception {
    try (TwoServers s = new TwoServers(dir)) {
      tune(s);
      s.alpha.status("a-status", new BridgeStatus.Config("to-beta"));
      s.pairAndStart(true);
      CompletableFuture<Integer> saidBefore = new CompletableFuture<>();
      atTheKeyCheck(s.alpha, () -> {
        saidBefore.complete(s.alpha.statuses().size());
        unpair(s.alpha, "to-beta");
      });
      s.proxy.cut(CutProxy.Seen.BOTH);
      int before = saidBefore.get(20, TimeUnit.SECONDS);
      await(() -> String.valueOf(s.beta.statusText("to-alpha")).contains("unpaired this pairing"),
          Duration.ofSeconds(20), "the other side is told: " + s.beta.statusText("to-alpha"));
      assertThat(TwoServers.up(s.alpha, "to-beta")).isFalse();
      assertThat(s.alpha.statuses().stream().skip(before)
          .map(a -> BridgeTest.state(a.message()))).doesNotContain("up");
    }
  }

  @Test
  void anUnpairWhileThePastedCodeIsPairingStaysUnpaired() throws Exception {
    try (TwoServers s = new TwoServers(dir)) {
      tune(s);
      s.alpha.pairing("to-beta", TwoServers.listening("beta", null));
      s.alpha.start();
      s.alpha.redeployPairing("to-beta",
          TwoServers.listening("beta", s.alpha.address("beta")));
      String code = s.alpha.side("to-beta").makeCode().text();
      s.beta.pairing("to-alpha", TwoServers.connecting(code));
      CompletableFuture<Void> unpaired = new CompletableFuture<>();
      atTheKeyCheck(s.beta, () -> {
        unpair(s.beta, "to-alpha");
        unpaired.complete(null);
      });
      s.beta.status("b-status", new BridgeStatus.Config("to-alpha"));
      s.beta.start();
      unpaired.get(20, TimeUnit.SECONDS);
      // long enough for the connection that was opening to have opened
      Thread.sleep(2_000);
      assertThat(TwoServers.up(s.beta, "to-alpha")).isFalse();
      assertThat(TwoServers.up(s.alpha, "to-beta")).isFalse();
      assertThat(s.beta.statusText("to-alpha")).contains("Unpaired here");
      assertThat(s.beta.statuses()).map(a -> BridgeTest.state(a.message())).doesNotContain("up");
    }
  }

  @Test
  void anUnpairAtAnyMomentAroundTheOpeningReachesTheOtherSide() throws Exception {
    int tries = 60;
    int told = 0;
    int refused = 0;
    int neither = 0;
    int upAfter = 0;
    try (TwoServers s = paired()) {
      for (int i = 0; i < tries; i++) {
        if (i > 0) {
          s.beta.pasteCode("to-alpha", s.alpha.side("to-beta").makeCode().text());
          await(() -> TwoServers.up(s.alpha, "to-beta") && TwoServers.up(s.beta, "to-alpha"),
              Duration.ofSeconds(30), "paired again");
        }
        long wait = i * 100_000L;
        CompletableFuture<Void> done = new CompletableFuture<>();
        atTheKeyCheck(s.alpha, () -> Thread.ofPlatform().start(() -> {
          long start = System.nanoTime();
          while (System.nanoTime() - start < wait) {
            Thread.onSpinWait();
          }
          unpair(s.alpha, "to-beta");
          done.complete(null);
        }));
        s.proxy.cut(CutProxy.Seen.BOTH);
        done.get(20, TimeUnit.SECONDS);
        boolean wasUp = false;
        boolean knows = false;
        boolean wasTold = false;
        long end = System.nanoTime() + Duration.ofSeconds(5).toNanos();
        while (!knows && System.nanoTime() - end < 0) {
          wasUp |= TwoServers.up(s.alpha, "to-beta");
          String text = String.valueOf(s.beta.statusText("to-alpha"));
          wasTold = text.contains("unpaired this pairing");
          knows = wasTold || text.contains("not paired");
          Thread.sleep(2);
        }
        wasUp |= TwoServers.up(s.alpha, "to-beta");
        told += wasTold ? 1 : 0;
        refused += knows && !wasTold ? 1 : 0;
        neither += knows ? 0 : 1;
        upAfter += wasUp ? 1 : 0;
      }
    }
    String count = "of " + tries + ": told " + told + ", refused " + refused + ", neither "
        + neither + "; up after the unpair " + upAfter;
    System.out.println("unpairing around the opening, " + count);
    assertThat(neither).as(count).isZero();
    assertThat(upAfter).as(count).isZero();
  }

  private TwoServers paired() throws Exception {
    TwoServers s = new TwoServers(dir);
    tune(s);
    s.pairAndStart(true);
    return s;
  }

  private static void tune(TwoServers s) {
    s.alpha.tune(t -> t.times(FAST, Duration.ofMillis(50), Duration.ofMillis(100)));
    s.beta.tune(t -> t.times(FAST, Duration.ofMillis(50), Duration.ofMillis(100)));
  }

  /** Runs once, as the pairing's keys make the last read of their check of a key. */
  private static void atTheKeyCheck(StandInServer server, Runnable then) {
    AtomicBoolean armed = new AtomicBoolean(true);
    server.afterSecretRead(name -> {
      if (name.equals("unpaired") && StackWalker.getInstance()
          .walk(frames -> frames.anyMatch(f -> f.getMethodName().equals("check")
              && f.getClassName().endsWith(".PairingKeys")))
          && armed.compareAndSet(true, false)) {
        then.run();
      }
    });
  }

  /** Unpairs on a thread of its own, as an operator does, and waits for it. */
  private static void unpair(StandInServer server, String pairing) {
    Thread thread = Thread.ofPlatform().start(() -> {
      try {
        server.side(pairing).unpair();
      } catch (com.modcron.node.NodeError e) {
        throw new AssertionError(e.getMessage(), e);
      }
    });
    try {
      thread.join(Duration.ofSeconds(10));
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
    }
  }
}
