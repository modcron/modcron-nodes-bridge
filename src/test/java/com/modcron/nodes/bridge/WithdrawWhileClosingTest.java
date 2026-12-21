// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.bridge;

import static com.modcron.nodes.bridge.TwoServers.json;
import static org.assertj.core.api.Assertions.assertThat;

import com.modcron.nodes.bridge.standin.StandInNode;
import java.lang.management.ManagementFactory;
import java.lang.management.ThreadMXBean;
import java.nio.file.Path;
import java.time.Duration;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * A withdrawal that arrives while this side's send is ending the connection on the sending thread
 * (as an engine's connection does when the other side cannot keep up) is answered without
 * waiting under the intake's lock: the close, which takes that lock, goes through, and the pairing
 * can stop. Before, the withdrawal held the lock waiting for the send, and the send's close waited
 * for the lock: the pairing never stopped.
 */
class WithdrawWhileClosingTest {
  @TempDir Path dir;

  @Test
  void aWithdrawalDuringASendThatEndsTheConnectionDoesNotHangThePairing() throws Exception {
    CountDownLatch firstMayGo = new CountDownLatch(1);
    CountDownLatch sendMayEnd = new CountDownLatch(1);
    AtomicInteger handed = new AtomicInteger();
    TwoServers s = new TwoServers(dir);
    boolean stuck = true;
    try {
      s.alpha.in("a-in", new BridgeIn.Config("to-beta", "n", null, null, null), (m, r) -> {});
      s.beta.in("b-in", new BridgeIn.Config("to-alpha", "x", null, null, null), (m, r) -> {});
      StandInNode<?> first = s.beta.out("b-out", new BridgeOut.Config("to-alpha", "n", null,
          null));
      StandInNode<?> call = s.beta.call("b-call", new BridgeCall.Config("to-alpha", "n", "wait",
          null, Duration.ofSeconds(1)));
      StandInNode<?> back = s.alpha.out("a-out", new BridgeOut.Config("to-beta", "x", null,
          null));
      s.pairAndStart();
      // alpha's worker for 'n' is held in the first message's hand-over, so the call waits queued
      // after it at alpha, in flight for beta, until beta withdraws it at its time limit
      s.alpha.busy(name -> {
        if (handed.incrementAndGet() == 1) {
          try {
            firstMayGo.await(20, TimeUnit.SECONDS);
          } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
          }
        }
        return false;
      });
      first.send(json("{\"n\": 1}"));
      TwoServers.await(() -> handed.get() == 1, Duration.ofSeconds(10), "the first being handed");
      call.send(json("{\"n\": 2}"));
      // alpha's next send holds its session's send lock and waits; then it ends the connection on
      // that thread
      s.alpha.endInNextSend(sendMayEnd);
      back.send(json("{\"n\": 3}"));
      // beta withdraws the call at 1 s: alpha's intake answers the withdrawal while its send waits
      TwoServers.await(WithdrawWhileClosingTest::withdrawing, Duration.ofSeconds(10),
          "alpha answering the withdrawal, waiting for the send");
      sendMayEnd.countDown();
      // the send's close needs the intake's lock: a withdrawal still waiting for the send lock
      // after it is a deadlock (the sender is a virtual thread, which a deadlock search does not
      // see, so the withdrawal's own thread is looked at)
      long end = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
      while (withdrawing() && System.nanoTime() < end) {
        Thread.sleep(50);
      }
      assertThat(withdrawing()).as("a withdrawal still waits for the send lock").isFalse();
      stuck = false;
    } finally {
      firstMayGo.countDown();
      if (!stuck) {
        s.close(); // a deadlocked pairing would never stop: left to the JVM's end instead
      }
    }
  }

  /** {@return whether a thread is answering a withdrawal now} */
  private static boolean withdrawing() {
    ThreadMXBean threads = ManagementFactory.getThreadMXBean();
    for (var t : threads.dumpAllThreads(false, false)) {
      for (StackTraceElement e : t.getStackTrace()) {
        if (e.getClassName().endsWith("side.Intake") && e.getMethodName().equals("withdraw")) {
          return true;
        }
      }
    }
    return false;
  }
}
