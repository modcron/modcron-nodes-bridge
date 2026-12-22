// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.bridge;

import static com.modcron.nodes.bridge.TwoServers.await;
import static com.modcron.nodes.bridge.TwoServers.json;
import static org.assertj.core.api.Assertions.assertThat;

import com.modcron.bridge.protocol.session.Dialler;
import com.modcron.node.Attachment;
import com.modcron.node.HeldCaller;
import com.modcron.node.Incoming;
import com.modcron.node.Logger;
import com.modcron.node.Member;
import com.modcron.node.MemberGone;
import com.modcron.node.Members;
import com.modcron.node.Message;
import com.modcron.node.NodeError;
import com.modcron.node.NodeMemory;
import com.modcron.node.OwnSecrets;
import com.modcron.nodes.bridge.standin.StandInMessage;
import com.modcron.nodes.bridge.standin.StandInNode;
import com.modcron.nodes.bridge.standin.StandInServer;
import java.nio.file.Path;
import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.CopyOnWriteArrayList;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import tools.jackson.databind.JsonNode;

/**
 * A message is handed over to the flow as it is, and Bridge In changes nothing in it afterwards: not
 * when the other side is told it was taken, and for a call not when the answer goes back. The
 * engine no longer copies a message at the hand-over ("The message is handed over as it is: do not
 * change it, or anything in it, after this call"), so what the flow holds is the very payload, tags
 * and attachments it was handed.
 *
 * <p>Beta is the engine's adapter (the real {@link EngineSideHost} on a {@link PairingLink}); its
 * Bridge In member keeps what it is handed and a deep copy taken at that moment. Alpha, a stand-in
 * server, sends with a Bridge Out and calls with a Bridge Call.
 */
class HandOverUnchangedTest {
  private static final Duration WITHIN = Duration.ofSeconds(20);

  @TempDir Path dir;

  /** What a member was handed, the parts it held then, and a deep copy of them taken then. */
  private record Handed(Message message, JsonNode payload, Set<String> tags,
      Map<String, Attachment> attachments, JsonNode payloadCopy, Set<String> tagsCopy,
      Map<String, byte[]> bytesCopy) {
    static Handed of(Message m) {
      Map<String, byte[]> bytes = new LinkedHashMap<>();
      m.attachments().forEach((name, a) -> bytes.put(name, a.copyBytes()));
      return new Handed(m, m.payload(), m.tags(), m.attachments(), m.payload().deepCopy(),
          Set.copyOf(m.tags()), bytes);
    }

    /** Asserts the message holds the same parts as when it was handed over, unchanged. */
    void unchanged() {
      assertThat(message.payload()).as("the same payload").isSameAs(payload);
      assertThat(message.payload()).as("the payload unchanged").isEqualTo(payloadCopy);
      assertThat(message.tags()).as("the same tags").isSameAs(tags);
      assertThat(message.tags()).as("the tags unchanged").isEqualTo(tagsCopy);
      assertThat(message.attachments()).as("the same attachments").isSameAs(attachments);
      assertThat(message.attachments().keySet()).isEqualTo(bytesCopy.keySet());
      for (Map.Entry<String, Attachment> a : attachments.entrySet()) {
        assertThat(message.attachments().get(a.getKey())).as("the same " + a.getKey())
            .isSameAs(a.getValue());
        assertThat(a.getValue().copyBytes()).as(a.getKey() + " unchanged")
            .isEqualTo(bytesCopy.get(a.getKey()));
      }
    }
  }

  /** A Bridge In member named 'orders' that keeps what it is handed; a call it answers at once. */
  private static final class OrdersIn implements Member {
    final List<Handed> emitted = new CopyOnWriteArrayList<>();
    final List<Handed> called = new CopyOnWriteArrayList<>();

    @Override public String nodeId() { return "in1"; }
    @Override public String name() { return "orders in"; }
    @Override public String namespaceId() { return "ns"; }
    @Override public String flowName() { return "flow-b"; }
    @Override public String type() { return "bridge-in"; }
    @Override public boolean enabled() { return true; }
    @Override public JsonNode shown() { return json("{\"name\": \"orders\"}"); }
    @Override public void serve(JsonNode request, Duration deadline, HeldCaller caller) {}

    @Override public void emit(Message message) {
      emitted.add(Handed.of(message));
    }

    @Override public void call(Message message, Duration deadline, HeldCaller caller)
        throws NodeError {
      called.add(Handed.of(message));
      var _ = caller.answer(message.withPayload(json("{\"ok\": true}")));
    }
  }

  /** What the engine gives a link, with the Bridge In 'orders' among its members. */
  private final class Engine implements EngineSideHost.View {
    final BridgePairing settings;
    final Map<String, String> secrets = new TreeMap<>();
    final OrdersIn orders = new OrdersIn();
    volatile String text;

    Engine(BridgePairing settings) {
      this.settings = settings;
    }

    @Override public String serviceName() { return "to-alpha"; }
    @Override public Members members() {
      return new Members() {
        @Override public long generation() { return 0; }
        @Override public List<Member> all() { return List.of(orders); }
      };
    }
    @Override public Logger log() {
      return new Logger() {
        @Override public void debug(String message) {}
        @Override public void info(String message) {}
        @Override public void warn(String message) {}
        @Override public void error(String message, Throwable cause) {}
      };
    }
    @Override public NodeMemory memory() { return NodeMemory.UNCOUNTED; }
    @Override public void statusText(String words) { text = words; }
    @Override public String serverId() { return "beta-id"; }
    @Override public String serverName() { return "beta"; }
    @Override public Message newMessage(Incoming incoming) {
      return new StandInMessage("m", null, incoming.traceId(), incoming.payload(), incoming.tags(),
          incoming.priority(), Map.of(), null, incoming.history(), null, 0);
    }
    @Override public OwnSecrets ownSecrets() {
      return new OwnSecrets() {
        @Override public Optional<String> get(String name) {
          synchronized (secrets) { return Optional.ofNullable(secrets.get(name)); }
        }
        @Override public void put(String name, String value) {
          synchronized (secrets) { secrets.put(name, value); }
        }
        @Override public boolean delete(String name) {
          synchronized (secrets) { return secrets.remove(name) != null; }
        }
        @Override public List<String> names() {
          synchronized (secrets) { return List.copyOf(secrets.keySet()); }
        }
      };
    }
    @Override public Path pluginData() { return dir.resolve("beta-data"); }
    @Override public Dialler dialler() { return Dialler.jdk(); }
  }

  private static boolean linkUp(PairingLink link) {
    try {
      return link.side().isUp();
    } catch (MemberGone e) {
      return false;
    }
  }

  private interface Body {
    void run(StandInNode<?> call, StandInNode<?> out, OrdersIn orders) throws Exception;
  }

  /** Alpha listens, with a Bridge Call and a Bridge Out to 'orders'; beta has the Bridge In. */
  private void withPairing(Body body) throws Exception {
    try (StandInServer alpha = new StandInServer("alpha", dir.resolve("alpha"))) {
      alpha.pairing("to-beta", TwoServers.listening("beta", null));
      StandInNode<?> call = alpha.call("a-call",
          new BridgeCall.Config("to-beta", "orders", null, null, Duration.ofSeconds(15)));
      StandInNode<?> out = alpha.out("a-out",
          new BridgeOut.Config("to-beta", "orders", null, null));
      alpha.start();
      alpha.redeployPairing("to-beta", TwoServers.listening("beta", alpha.address("beta")));
      Engine engine = new Engine(TwoServers.connecting(alpha.side("to-beta").makeCode().text()));
      PairingLink link = new PairingLink(Duration.ofMillis(20), Duration.ofMillis(200));
      link.begin(engine, () -> engine.settings);
      try {
        await(() -> linkUp(link), WITHIN, "up: " + engine.text);
        await(() -> TwoServers.side(alpha, "to-beta").lastOffers() != null, WITHIN, "offers");
        body.run(call, out, engine.orders);
      } finally {
        link.stop();
      }
    }
  }

  private static Message withTagAndAttachment(StandInNode<?> node) {
    return node.message(json("{\"n\": 1, \"rows\": [{\"i\": 1, \"v\": \"ab\"}]}"))
        .withTags(Set.of("blue"))
        .withAttachment("f.bin", "application/octet-stream", new byte[] {1, 2, 3, 4, 5});
  }

  @Test
  void aMessageSentIsUnchangedAfterItWasHandedOverAndTheOtherSideToldItWasTaken()
      throws Exception {
    withPairing((call, out, orders) -> {
      out.deliver(withTagAndAttachment(out));
      await(() -> orders.emitted.size() == 1, WITHIN, "handed over: " + out.errors());
      await(() -> out.inboxSize() == 0, WITHIN, "the other side told it was taken");
      Thread.sleep(500);
      Handed handed = orders.emitted.getFirst();
      assertThat(handed.tagsCopy()).as("its tag came over").contains("blue");
      assertThat(handed.bytesCopy()).as("its attachment came over").containsKey("f.bin");
      handed.unchanged();
      assertThat(out.errors()).isEmpty();
    });
  }

  @Test
  void aMessageCalledIsUnchangedAfterItWasHandedOverAndAnswered() throws Exception {
    withPairing((call, out, orders) -> {
      call.deliver(withTagAndAttachment(call));
      await(() -> call.out().size() == 1, WITHIN, "the answer: " + call.errors());
      Thread.sleep(500);
      assertThat(orders.called).hasSize(1);
      Handed handed = orders.called.getFirst();
      assertThat(handed.tagsCopy()).as("its tag came over").contains("blue");
      assertThat(handed.bytesCopy()).as("its attachment came over").containsKey("f.bin");
      handed.unchanged();
      assertThat(call.errors()).isEmpty();
    });
  }
}
