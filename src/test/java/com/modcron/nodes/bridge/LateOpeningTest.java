// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.bridge;

import static org.assertj.core.api.Assertions.assertThat;

import com.modcron.bridge.protocol.Chunk;
import com.modcron.bridge.protocol.Frame;
import com.modcron.bridge.protocol.session.Link;
import com.modcron.bridge.protocol.session.Session;
import com.modcron.bridge.protocol.session.SessionListener;
import com.modcron.bridge.protocol.session.Timing;
import com.modcron.node.OwnSecrets;
import com.modcron.nodes.bridge.side.PairingKeys;
import com.modcron.nodes.bridge.standin.StandInServer;
import java.nio.ByteBuffer;
import java.nio.file.Path;
import java.security.SecureRandom;
import java.time.Clock;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Queue;
import java.util.TreeMap;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * Connections to a listening pairing that open late or replace one another, message by message: the
 * connecting side is a session of the test's own, on a wire the test carries.
 */
class LateOpeningTest {
  private static final String REPLACED = "replaced by a newer connection";
  private static final String ENDED = "the pairing this connection was made with has ended here";

  private final SecureRandom random = new SecureRandom();
  private final ScheduledExecutorService scheduler = Executors.newSingleThreadScheduledExecutor();
  private StandInServer alpha;

  @TempDir Path dir;

  @BeforeEach
  void start() throws Exception {
    alpha = new StandInServer("alpha", dir);
    alpha.pairing("to-beta", TwoServers.listening("beta", null));
    alpha.status("a-status", new BridgeStatus.Config("to-beta"));
    alpha.start();
  }

  @AfterEach
  void stop() {
    alpha.close();
    scheduler.shutdownNow();
  }

  @Test
  void aReplacedConnectionIsClosedInWords() throws Exception {
    Secrets secrets = new Secrets();
    String code = code();
    Wire older = new Wire(secrets, code);
    older.open();
    Wire newer = new Wire(secrets, code);
    newer.open();
    older.carry();
    assertThat(older.closed).isEqualTo(REPLACED);
    assertThat(newer.isOpen()).isTrue();
  }

  @Test
  void aConnectionOfAnEarlierPairingThatOpensLateLeavesThePresentOneAlone() throws Exception {
    Secrets earlier = new Secrets();
    String first = code();
    new Wire(earlier, first).open();
    Wire late = new Wire(earlier, first);
    late.upToItsHello();
    Wire present = new Wire(new Secrets(), code());
    present.open();

    late.carry();

    assertThat(late.closed).isEqualTo(ENDED);
    present.carry();
    assertThat(present.closed).isNull();
    assertThat(present.isOpen()).isTrue();
    assertThat(TwoServers.up(alpha, "to-beta")).isTrue();
  }

  @Test
  void anOlderConnectionWhoseKeyIsNoLongerPinnedGoesWithTheLateOne() throws Exception {
    Secrets secrets = new Secrets();
    String code = code();
    Wire older = new Wire(secrets, code);
    older.open();
    Wire late = new Wire(secrets, code);
    late.upToItsHello();
    codeWithoutClosing();

    late.carry();
    older.carry();

    assertThat(late.closed).isEqualTo(ENDED);
    assertThat(older.closed).isEqualTo(ENDED);
    assertThat(TwoServers.up(alpha, "to-beta")).isFalse();
  }

  @Test
  void aPairingThatEndsWhileTheNewerConnectionTakesOverIsNotSaidUpAgain() throws Exception {
    Secrets secrets = new Secrets();
    String code = code();
    Wire older = new Wire(secrets, code);
    older.open();
    Wire newer = new Wire(secrets, code);
    // as the one replaced is closed, between becoming current and being told
    older.whenClosedHere = this::codeWithoutClosing;

    newer.open();

    assertThat(alpha.statuses().stream().map(a -> BridgeTest.state(a.message()))
        .filter(w -> w.equals("up") || w.equals("down"))).containsExactly("up");
  }

  private String code() throws Exception {
    return alpha.side("to-beta").makeCode().text();
  }

  /** A new code in the pairing's secrets, its connections not yet closed for it. */
  private void codeWithoutClosing() {
    try {
      new PairingKeys(alpha.secrets("to-beta"), null, Clock.systemUTC(), random)
          .make(null, "alpha");
    } catch (com.modcron.node.NodeError e) {
      throw new AssertionError(e.getMessage(), e);
    }
  }

  /** One connection: the test's session, the pairing's, and the messages between them. */
  private final class Wire implements SessionListener {
    private final Queue<byte[]> toAlpha = new ArrayDeque<>();
    private final Queue<byte[]> toBeta = new ArrayDeque<>();
    private final Session far;
    private final Session near;
    private boolean dropped;
    Runnable whenClosedHere = () -> {};
    String closed;

    Wire(Secrets secrets, String code) throws Exception {
      near = alpha.side("to-beta").accept(new Link() {
        @Override
        public CompletableFuture<Void> send(ByteBuffer message) {
          return queue(toBeta, message);
        }

        @Override
        public void close(String reason) {
          dropped = true;
          whenClosedHere.run();
        }
      });
      PairingKeys keys = new PairingKeys(secrets, code, Clock.systemUTC(), random);
      far = Session.connecting(new Link() {
        @Override
        public CompletableFuture<Void> send(ByteBuffer message) {
          return queue(toAlpha, message);
        }

        @Override
        public void close(String reason) {
          near.linkClosed(reason);
        }
      }, keys, this, new Frame.Hello(Session.PROTOCOL_VERSION, Frame.Kind.SERVER, "beta-id",
          "beta", "test", 1 << 20, 1 << 20, null), Timing.PROTOCOL, scheduler, random);
    }

    private CompletableFuture<Void> queue(Queue<byte[]> to, ByteBuffer message) {
      byte[] bytes = new byte[message.remaining()];
      message.get(bytes);
      to.add(bytes);
      return CompletableFuture.completedFuture(null);
    }

    /** Carries what waits, both ways, until nothing does. */
    void carry() {
      while (!toAlpha.isEmpty() || !toBeta.isEmpty()) {
        if (!toBeta.isEmpty()) {
          far.received(ByteBuffer.wrap(toBeta.remove()));
        } else {
          near.received(ByteBuffer.wrap(toAlpha.remove()));
        }
      }
      if (dropped) {
        far.linkClosed(null);
      }
    }

    void open() {
      carry();
      assertThat(far.isOpen()).as("open: %s", closed).isTrue();
    }

    /** The handshake, so that the pairing has checked the key; the hello stays on the wire. */
    void upToItsHello() {
      near.received(ByteBuffer.wrap(toAlpha.remove()));
      far.received(ByteBuffer.wrap(toBeta.remove()));
      near.received(ByteBuffer.wrap(toAlpha.remove()));
      assertThat(toAlpha).as("the hello, not yet carried").isNotEmpty();
    }

    boolean isOpen() {
      return far.isOpen();
    }

    @Override
    public void opened(Session session, Frame.Hello other) {}

    @Override
    public void frame(Session session, Frame frame) {}

    @Override
    public void chunk(Session session, Chunk chunk) {}

    @Override
    public void closed(Session session, String reason) {
      closed = reason;
    }
  }

  /** The connecting side's secrets, kept in memory. */
  private static final class Secrets implements OwnSecrets {
    private final Map<String, String> values = new TreeMap<>();

    @Override
    public Optional<String> get(String name) {
      return Optional.ofNullable(values.get(name));
    }

    @Override
    public void put(String name, String value) {
      values.put(name, value);
    }

    @Override
    public boolean delete(String name) {
      return values.remove(name) != null;
    }

    @Override
    public List<String> names() {
      return new ArrayList<>(values.keySet());
    }
  }
}
