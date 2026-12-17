// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.bridge;

import static com.modcron.nodes.bridge.TwoServers.await;
import static com.modcron.nodes.bridge.TwoServers.json;
import static org.assertj.core.api.Assertions.assertThat;

import com.modcron.bridge.protocol.session.Dialler;
import com.modcron.node.HeldCaller;
import com.modcron.node.Incoming;
import com.modcron.node.Logger;
import com.modcron.node.Member;
import com.modcron.node.MemberGone;
import com.modcron.node.Members;
import com.modcron.node.Message;
import com.modcron.node.NodeError;
import com.modcron.node.NodeMemory;
import com.modcron.node.OutputInfo;
import com.modcron.node.OwnSecrets;
import com.modcron.node.Overloaded;
import com.modcron.node.TriggerDisabled;
import com.modcron.node.TriggerHost;
import com.modcron.nodes.bridge.standin.StandInMessage;
import com.modcron.nodes.bridge.standin.StandInNode;
import com.modcron.nodes.bridge.standin.StandInServer;
import java.lang.reflect.Proxy;
import java.nio.file.Path;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.TreeMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import tools.jackson.databind.JsonNode;

/**
 * A call into a Bridge In with nothing on its reply connector is refused at once, in words, rather
 * than held until the caller's time runs out; a send is delivered whatever is wired there. Into a
 * full inbox after it (the engine refuses the emit whole), a call and a send are held on the
 * sending side and each taken once there is room; a stop meanwhile finishes and loses nothing.
 *
 * <p>The member hands what it gets to a real {@link BridgeIn} on its own trigger host, as the
 * engine does. A server before Node API 0.17 answers {@code replyConnected()} with {@code true}
 * (its default), so there a call is held as before: the {@code true} test is that case too.
 */
class ReplyConnectedTest {
  private static final Duration WITHIN = Duration.ofSeconds(20);
  private static final Duration CALL_TIME = Duration.ofSeconds(15);

  @TempDir Path dir;

  /** What the engine gives a link, with one Bridge In among its members. */
  private final class Engine implements EngineSideHost.View {
    final BridgePairing settings;
    final Map<String, String> secrets = new TreeMap<>();
    final List<Member> members = new CopyOnWriteArrayList<>();
    volatile String text;

    Engine(BridgePairing settings) {
      this.settings = settings;
    }

    @Override public String serviceName() { return "to-alpha"; }
    @Override public Members members() {
      return new Members() {
        @Override public long generation() { return 0; }
        @Override public List<Member> all() { return List.copyOf(members); }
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

  /**
   * A Bridge In member named 'orders': what it is handed goes to a real {@link BridgeIn} on a
   * trigger host that says whether its reply connector is wired, and answers what it holds.
   */
  private static final class OrdersIn implements Member {
    final AtomicBoolean replyConnected = new AtomicBoolean();
    /** The next node's inbox is at its limit: the engine refuses an emit whole (Overloaded). */
    final AtomicBoolean full = new AtomicBoolean();
    /** The flow was stopped: this handle is stale, as the engine's is (MemberGone). */
    final AtomicBoolean gone = new AtomicBoolean();
    final AtomicInteger refused = new AtomicInteger();
    final List<Message> emitted = new CopyOnWriteArrayList<>();
    final List<Message> held = new CopyOnWriteArrayList<>();
    final BridgeIn node = new BridgeIn();
    final BridgeIn.Config config =
        new BridgeIn.Config("to-alpha", "orders", null, null, "none");

    @SuppressWarnings("unchecked")
    final TriggerHost<BridgeIn.Config> host = (TriggerHost<BridgeIn.Config>) Proxy.newProxyInstance(
        TriggerHost.class.getClassLoader(), new Class<?>[] {TriggerHost.class},
        (proxy, method, args) -> switch (method.getName()) {
          case "replyConnected" -> replyConnected.get();
          case "config" -> config;
          case "outputs" -> List.of(new OutputInfo("out", true, List.of()));
          case "emit" -> {
            refuseWhenFull();
            emitted.add((Message) args[1]);
            yield null;
          }
          case "emitHeld" -> {
            refuseWhenFull();
            Message m = (Message) args[1];
            held.add(m);
            // wired, the flow answers at once; unwired, nothing ever answers: the caller waits
            if (replyConnected.get()) {
              var _ = ((HeldCaller) args[3]).answer(m.withPayload(json("{\"ok\": true}")));
            }
            yield null;
          }
          case "toString" -> "the trigger host of 'orders in'";
          default -> throw new UnsupportedOperationException(method.getName());
        });

    private void refuseWhenFull() {
      if (full.get()) {
        refused.incrementAndGet();
        throw new Overloaded("the next node's inbox holds as many messages as it may");
      }
    }

    private void goneWhenStopped() {
      if (gone.get()) {
        throw new MemberGone("'orders in' is no longer deployed; read the members again");
      }
    }

    @Override public String nodeId() { return "in1"; }
    @Override public String name() { return "orders in"; }
    @Override public String namespaceId() { return "ns"; }
    @Override public String flowName() { return "flow-b"; }
    @Override public String type() { return "bridge-in"; }
    @Override public boolean enabled() { return true; }
    @Override public JsonNode shown() { return json("{\"name\": \"orders\"}"); }
    @Override public void serve(JsonNode request, Duration deadline, HeldCaller caller) {}

    @Override public void emit(Message message) throws NodeError {
      goneWhenStopped();
      try {
        node.emit(host, message);
      } catch (NodeError | TriggerDisabled e) {
        throw e; // the engine passes the member's own refusals on as they are
      } catch (Exception e) {
        throw new NodeError("'orders in' failed: " + e.getMessage(), e);
      }
    }

    @Override public void call(Message message, Duration deadline, HeldCaller caller)
        throws NodeError {
      goneWhenStopped();
      try {
        node.call(host, message, deadline, caller);
      } catch (NodeError | TriggerDisabled e) {
        throw e; // the engine passes the member's own refusals on as they are
      } catch (Exception e) {
        throw new NodeError("'orders in' failed: " + e.getMessage(), e);
      }
    }
  }

  private static boolean linkUp(PairingLink link) {
    try {
      return link.side().isUp();
    } catch (MemberGone e) {
      return false;
    }
  }

  private interface Body {
    void run(StandInNode<?> call, StandInNode<?> out, OrdersIn orders, Engine engine,
        PairingLink link) throws Exception;
  }

  /**
   * Alpha listens, with a Bridge Call and a Bridge Out to 'orders'; beta, the engine's adapter,
   * has the Bridge In 'orders'.
   */
  private void withPairing(boolean replyConnected, Body body) throws Exception {
    withPairing(replyConnected, CALL_TIME, body);
  }

  private void withPairing(boolean replyConnected, Duration callTime, Body body)
      throws Exception {
    try (StandInServer alpha = new StandInServer("alpha", dir.resolve("alpha"))) {
      alpha.pairing("to-beta", TwoServers.listening("beta", null));
      StandInNode<?> call = alpha.call("a-call",
          new BridgeCall.Config("to-beta", "orders", null, null, callTime));
      StandInNode<?> out = alpha.out("a-out",
          new BridgeOut.Config("to-beta", "orders", null, null));
      alpha.start();
      alpha.redeployPairing("to-beta", TwoServers.listening("beta", alpha.address("beta")));
      Engine engine = new Engine(TwoServers.connecting(alpha.side("to-beta").makeCode().text()));
      OrdersIn orders = new OrdersIn();
      orders.replyConnected.set(replyConnected);
      engine.members.add(orders);
      PairingLink link = new PairingLink(Duration.ofMillis(20), Duration.ofMillis(200));
      link.begin(engine, () -> engine.settings);
      try {
        await(() -> linkUp(link), WITHIN, "up: " + engine.text);
        await(() -> TwoServers.side(alpha, "to-beta").lastOffers() != null, WITHIN, "offers");
        body.run(call, out, orders, engine, link);
      } finally {
        link.stop();
      }
    }
  }

  @Test
  void aCallWithNothingOnTheReplyConnectorIsRefusedAtOnceInWords() throws Exception {
    withPairing(false, (call, out, orders, engine, link) -> {
      long start = System.nanoTime();
      call.send(json("{\"n\": 1}"));
      await(() -> call.errors().size() == 1, WITHIN, "the refusal");
      Duration took = Duration.ofNanos(System.nanoTime() - start);
      assertThat(call.errors().getFirst().what())
          .isEqualTo("nothing is connected to the reply connector of 'orders'; this call gets no"
              + " answer");
      // well before the call's own time runs out
      assertThat(took).isLessThan(CALL_TIME.dividedBy(3));
      assertThat(call.out()).isEmpty();
      assertThat(orders.held).isEmpty();
      assertThat(orders.emitted).isEmpty();
    });
  }

  @Test
  void aCallWithTheReplyConnectorWiredIsHeldAndAnsweredAsBefore() throws Exception {
    withPairing(true, (call, out, orders, engine, link) -> {
      call.send(json("{\"n\": 1}"));
      await(() -> call.out().size() == 1, WITHIN, "the answer: " + call.errors());
      assertThat(call.out().getFirst().message().payload().get("ok").asBoolean()).isTrue();
      assertThat(call.errors()).isEmpty();
      assertThat(orders.held).hasSize(1);
    });
  }

  @Test
  void aRedeployThatWiresTheReplyConnectorIsReadOnTheNextCall() throws Exception {
    withPairing(false, (call, out, orders, engine, link) -> {
      call.send(json("{\"n\": 1}"));
      await(() -> call.errors().size() == 1, WITHIN, "the refusal");
      orders.replyConnected.set(true); // the flow redeployed, this node kept running
      call.send(json("{\"n\": 2}"));
      await(() -> call.out().size() == 1, WITHIN, "the answer: " + call.errors());
      assertThat(call.errors()).hasSize(1);
      assertThat(orders.held).hasSize(1);
    });
  }

  @Test
  void aSendWithNothingOnTheReplyConnectorIsStillDelivered() throws Exception {
    withPairing(false, (call, out, orders, engine, link) -> {
      out.send(json("{\"n\": 1}"));
      await(() -> orders.emitted.size() == 1, WITHIN, "delivered");
      assertThat(orders.emitted.getFirst().payload().get("n").asInt()).isEqualTo(1);
      assertThat(out.errors()).isEmpty();
      assertThat(orders.held).isEmpty();
    });
  }

  @Test
  void aSendAndACallIntoAFullInboxAreHeldAndEachTakenOnceThereIsRoom() throws Exception {
    // the call's time outlasts the busy waits, which grow each time (up to 30 s between offers)
    withPairing(true, Duration.ofSeconds(90), (call, out, orders, engine, link) -> {
      orders.full.set(true);
      out.send(json("{\"n\": 1}"));
      call.send(json("{\"n\": 2}"));
      // refused whole, said busy: held on the sending side, nothing lost, nothing failed
      try {
        await(() -> orders.refused.get() >= 1 && out.inboxSize() == 1 && out.errors().isEmpty()
            && call.errors().isEmpty(), WITHIN, "refused and held");
      } catch (AssertionError e) {
        throw new AssertionError(e.getMessage() + ": refused " + orders.refused.get()
            + ", Bridge Out inbox " + out.inboxSize() + ", out errors " + out.errors()
            + ", call errors " + call.errors(), e);
      }
      assertThat(orders.emitted).isEmpty();
      assertThat(orders.held).isEmpty();
      assertThat(out.errors()).isEmpty();
      assertThat(call.errors()).isEmpty();
      assertThat(out.inboxSize()).isEqualTo(1);

      orders.full.set(false);
      try {
        await(() -> orders.emitted.size() == 1 && call.out().size() == 1,
            Duration.ofSeconds(60), "taken once there is room");
      } catch (AssertionError e) {
        throw new AssertionError(e.getMessage() + ": emitted " + orders.emitted.size() + ", held "
            + orders.held.size() + ", answered " + call.out().size() + ", refused "
            + orders.refused.get() + ", call errors " + call.errors(), e);
      }
      Thread.sleep(1500);
      assertThat(orders.emitted).hasSize(1);
      assertThat(orders.held).hasSize(1);
      assertThat(call.errors()).isEmpty();
      await(() -> out.inboxSize() == 0, WITHIN, "the send leaves Bridge Out's inbox");
    });
  }

  @Test
  void aStopWhileTheInboxIsFullFinishesAndTheSendWaitsTheCallEndsInWords() throws Exception {
    Duration callTime = Duration.ofSeconds(4);
    withPairing(true, callTime, (call, out, orders, engine, link) -> {
      orders.full.set(true);
      out.send(json("{\"n\": 1}"));
      call.send(json("{\"n\": 2}"));
      await(() -> orders.refused.get() >= 2, WITHIN, "refused: " + orders.refused.get());

      // the flow stops: its handle goes stale and it leaves the members
      orders.gone.set(true);
      engine.members.clear();
      // then the pairing stops too; neither waits for the full inbox
      long start = System.nanoTime();
      Thread stopping = Thread.ofVirtual().start(link::stop);
      stopping.join(Duration.ofSeconds(10));
      assertThat(stopping.isAlive()).as("the stop finished").isFalse();
      assertThat(Duration.ofNanos(System.nanoTime() - start)).isLessThan(Duration.ofSeconds(6));

      // the call ends by its own time, in words; the send stays in Bridge Out's inbox
      await(() -> call.errors().size() == 1, WITHIN, "the call ends");
      assertThat(call.errors().getFirst().what()).contains("no answer within 4 s");
      assertThat(call.out()).isEmpty();
      assertThat(out.errors()).isEmpty();
      assertThat(out.inboxSize()).isEqualTo(1);
      assertThat(orders.emitted).isEmpty();
      assertThat(orders.held).isEmpty();
    });
  }
}
