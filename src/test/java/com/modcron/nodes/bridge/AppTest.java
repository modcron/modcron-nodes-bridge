// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.bridge;

import static com.modcron.nodes.bridge.TwoServers.await;
import static com.modcron.nodes.bridge.TwoServers.json;
import static org.assertj.core.api.Assertions.assertThat;

import com.modcron.bridge.protocol.session.Timing;
import com.modcron.nodes.bridge.standin.CutProxy;
import com.modcron.nodes.bridge.standin.StandInNode;
import com.modcron.nodes.bridge.standin.StandInServer;
import com.modcron.nodes.bridge.standin.TestApp;
import java.net.URI;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Random;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.locks.ReentrantReadWriteLock;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** A server bridged to an app using the bridge library, through a proxy that cuts. */
class AppTest {
  static final Timing FAST = new Timing(Duration.ofMillis(200), Duration.ofMillis(800));

  @TempDir Path dir;
  TestApp app;
  CutProxy proxy;
  StandInServer server;
  StandInNode<?> notes;
  StandInNode<?> invites;

  @BeforeEach
  void pair() throws Exception {
    app = new TestApp(dir.resolve("app"), FAST);
    app.start();
    proxy = new CutProxy(app.port());
    String code = app.pairingCode(URI.create("ws://127.0.0.1:" + proxy.port()
        + "/modcron-bridge"));
    server = new StandInServer("modcron", dir.resolve("modcron"));
    server.tune(t -> t.times(FAST, Duration.ofMillis(50), Duration.ofMillis(100)));
    server.pairing("app", TwoServers.connecting(code));
    server.in("signups", new BridgeIn.Config("app", "signup", null, null, null), (m, r) -> {});
    server.in("credit", new BridgeIn.Config("app", "credit-check", "Checks credit", null, null),
        (m, reply) -> reply.answer(m.withPayload(json("{\"approved\": "
            + (m.payload().get("amount").asInt() < 100) + "}"))));
    notes = server.out("notes", new BridgeOut.Config("app", "note", null, null));
    invites = server.call("invites", new BridgeCall.Config("app", "create-invite", null, null,
        Duration.ofSeconds(5)));
    server.start();
    await(() -> TwoServers.up(server, "app") && app.bridge().status().isUp(),
        Duration.ofSeconds(20), "paired and up");
  }

  @AfterEach
  void stop() throws Exception {
    server.close();
    app.close();
    proxy.close();
  }

  @Test
  void eventsCallsAndOffersBothWays() throws Exception {
    for (int i = 0; i < 100; i++) {
      app.bridge().send(new TestApp.Signup("a" + i + "@example.com", i));
      notes.send(json("{\"n\": " + i + "}"));
    }
    invites.send(json("{\"email\": \"ann@example.com\"}"));
    TestApp.CreditAnswer credit = app.bridge().call("credit-check", new TestApp.CreditCheck(50),
        Duration.ofSeconds(5), TestApp.CreditAnswer.class);
    assertThat(credit.approved()).isTrue();

    await(() -> server.arrived().stream().filter(a -> a.nodeId().equals("signups")).count() == 100
        && app.notes().size() == 100 && invites.out().size() == 1, Duration.ofSeconds(20),
        "events both ways and the invite");
    assertThat(server.arrived().stream().filter(a -> a.nodeId().equals("signups"))
        .map(a -> a.message().payload().get("n").asInt()).toList())
        .isEqualTo(BridgeTest.range(100));
    assertThat(app.notes()).isEqualTo(BridgeTest.range(100));
    assertThat(invites.out().getFirst().message().payload().get("link").asString())
        .isEqualTo("https://example.com/invite/ann@example.com");
    // the app's hop travels with its event
    assertThat(server.arrived().getFirst().message().history().getFirst().nodeName())
        .isEqualTo("event signup");
    assertThat(TwoServers.side(server, "app").choices("name")).extracting(c -> c.value())
        .containsExactly("signup");
    assertThat(TwoServers.side(server, "app").choices("to")).extracting(c -> c.value())
        .containsExactlyInAnyOrder("note", "create-invite");
  }

  @Test
  void halfOpenCutsAndRestartsOfBothLoseNothingAndRepeatNothing() throws Exception {
    int n = Integer.getInteger("bridge.app-messages", 2_000);
    ReentrantReadWriteLock restarting = new ReentrantReadWriteLock();
    List<Thread> producers = new ArrayList<>();
    producers.add(Thread.ofVirtual().start(() -> {
      for (int i = 0; i < n; i++) {
        restarting.readLock().lock();
        try {
          app.bridge().send(new TestApp.Signup("x@example.com", i));
        } finally {
          restarting.readLock().unlock();
        }
        ReliabilityTest.sleep(i % 10 == 9 ? 10 : 0);
      }
    }));
    producers.add(Thread.ofVirtual().start(() -> {
      for (int i = 0; i < n; i++) {
        restarting.readLock().lock();
        try {
          notes.send(json("{\"n\": " + i + "}"));
        } finally {
          restarting.readLock().unlock();
        }
        ReliabilityTest.sleep(i % 10 == 9 ? 10 : 0);
      }
    }));
    AtomicBoolean done = new AtomicBoolean();
    Random random = new Random(11);
    List<String> chaos = new ArrayList<>();
    Thread chaosThread = Thread.ofVirtual().start(() -> {
      boolean serverRestarted = false;
      boolean appRestarted = false;
      while (!done.get()) {
        ReliabilityTest.sleep(150 + random.nextInt(300));
        long arrived = (long) signups().size() + app.notes().size();
        try {
          if (!serverRestarted && arrived > 2L * n / 3) {
            serverRestarted = true;
            chaos.add("restart server");
            ReliabilityTest.restart(server, restarting);
          } else if (!appRestarted && arrived > 4L * n / 3) {
            appRestarted = true;
            chaos.add("restart app");
            restarting.writeLock().lock();
            try {
              app.stop();
              app.start();
            } finally {
              restarting.writeLock().unlock();
            }
          } else {
            CutProxy.Seen seen = List.of(CutProxy.Seen.BOTH, CutProxy.Seen.CONNECTING_ONLY,
                CutProxy.Seen.LISTENING_ONLY).get(random.nextInt(3));
            chaos.add("cut " + seen);
            proxy.cut(seen);
          }
        } catch (Exception e) {
          chaos.add("failed: " + e);
        }
      }
    });
    try {
      await(() -> signups().size() >= n && app.notes().size() >= n, Duration.ofMinutes(5),
          "all messages both ways");
      ReliabilityTest.sleep(1000);
    } finally {
      done.set(true);
      chaosThread.join();
      for (Thread p : producers) {
        p.join();
      }
    }
    assertThat(chaos).contains("restart server", "restart app").doesNotContain("failed");
    assertThat(signups()).isEqualTo(BridgeTest.range(n));
    assertThat(app.notes()).isEqualTo(BridgeTest.range(n));
    await(() -> notes.inboxSize() == 0, Duration.ofSeconds(20), "the inbox empty");
  }

  private List<Integer> signups() {
    return server.arrived().stream().filter(a -> a.nodeId().equals("signups"))
        .map(a -> a.message().payload().get("n").asInt()).toList();
  }
}
