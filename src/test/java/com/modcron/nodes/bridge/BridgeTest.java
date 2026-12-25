// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.bridge;

import static com.modcron.nodes.bridge.TwoServers.await;
import static com.modcron.nodes.bridge.TwoServers.json;
import static org.assertj.core.api.Assertions.assertThat;

import com.modcron.bridge.protocol.Frame;
import com.modcron.node.Hop;
import com.modcron.node.Message;
import com.modcron.nodes.bridge.standin.StandInMessage;
import com.modcron.nodes.bridge.standin.StandInNode;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** Two servers bridged: events, calls and status, both ways. */
class BridgeTest {
  @TempDir Path dir;

  @Test
  void eventsGoBothWaysInOrderOnceEach() throws Exception {
    try (TwoServers s = new TwoServers(dir)) {
      s.alpha.in("a-in", new BridgeIn.Config("to-beta", "orders", "Orders from beta", null, null),
          (m, r) -> {});
      s.beta.in("b-in", new BridgeIn.Config("to-alpha", "invoices", "Invoices from alpha",
          null, null),
          (m, r) -> {});
      StandInNode<?> toAlpha = s.beta.out("b-out",
          new BridgeOut.Config("to-alpha", "orders", null, null));
      StandInNode<?> toBeta = s.alpha.out("a-out",
          new BridgeOut.Config("to-beta", "invoices", null, null));
      s.pairAndStart();

      for (int i = 0; i < 200; i++) {
        toAlpha.send(json("{\"n\": " + i + "}"));
        toBeta.send(json("{\"n\": " + i + "}"));
      }
      await(() -> s.alpha.arrived().size() == 200 && s.beta.arrived().size() == 200,
          Duration.ofSeconds(30), "200 each way");
      assertThat(numbers(s.alpha.arrived())).isEqualTo(range(200));
      assertThat(numbers(s.beta.arrived())).isEqualTo(range(200));
      await(() -> toAlpha.inboxSize() == 0 && toBeta.inboxSize() == 0, Duration.ofSeconds(10),
          "inboxes empty once acknowledged");
      assertThat(toAlpha.errors()).isEmpty();
      // with no cut, nothing is sent twice
      assertThat(s.beta.side("to-alpha").counts()).containsEntry("sent", 200L)
          .containsEntry("repeatsSkipped", 0L);
      assertThat(s.alpha.side("to-beta").counts()).containsEntry("sent", 200L)
          .containsEntry("repeatsSkipped", 0L);
    }
  }

  @Test
  void aCallIsAnsweredFromTheOtherServer() throws Exception {
    try (TwoServers s = new TwoServers(dir)) {
      s.alpha.in("a-in", new BridgeIn.Config("to-beta", "double", "Doubles n", null, null),
          (m, reply) -> reply.answer(m.withPayload(json("{\"twice\": "
              + m.payload().get("n").asInt() * 2 + "}"))));
      StandInNode<?> call = s.beta.call("b-call",
          new BridgeCall.Config("to-alpha", "double", null, null, Duration.ofSeconds(10)));
      s.pairAndStart();

      Message sent = call.send(json("{\"n\": 21}"));
      await(() -> call.out().size() == 1, Duration.ofSeconds(10), "the answer");
      Message answer = call.out().getFirst().message();
      assertThat(answer.payload().get("twice").asInt()).isEqualTo(42);
      assertThat(answer.traceId()).isEqualTo(sent.traceId());
      assertThat(s.alpha.arrived().getFirst().message().traceId()).isEqualTo(sent.traceId());
      await(() -> call.inboxSize() == 0, Duration.ofSeconds(5), "the call leaves the inbox");
    }
  }

  @Test
  void aCallToABridgeInThatNeverAnswersSaysToCheckItsReplyConnector() throws Exception {
    try (TwoServers s = new TwoServers(dir)) {
      s.alpha.in("a-in", new BridgeIn.Config("to-beta", "silent", null, null, null), (m, r) -> {});
      StandInNode<?> call = s.beta.call("b-call",
          new BridgeCall.Config("to-alpha", "silent", null, null, Duration.ofSeconds(1)));
      s.pairAndStart();
      call.send(json("{}"));
      await(() -> call.errors().size() == 1, Duration.ofSeconds(10), "the error");
      // two 1 s timers race: the call's own, and the stand-in engine's caller timer that
      // answers for a Bridge In that never does; either one says it in words
      assertThat(call.errors().getFirst().what()).matches(
          "taken by alpha, but no answer within 1 s \\(is Bridge In's reply connected\\?\\)"
              + "|alpha: no answer within the caller's time");
    }
  }

  @Test
  void aNameTheOtherSideDoesNotTakeIsAnErrorInWords() throws Exception {
    try (TwoServers s = new TwoServers(dir)) {
      s.alpha.in("a-in", new BridgeIn.Config("to-beta", "orders", null, null, null), (m, r) -> {});
      StandInNode<?> out = s.beta.out("b-out", new BridgeOut.Config("to-alpha", "invite", null,
          null));
      s.pairAndStart();
      await(() -> TwoServers.side(s.beta, "to-alpha").lastOffers() != null, Duration.ofSeconds(5),
          "offers");
      out.send(json("{}"));
      await(() -> out.errors().size() == 1, Duration.ofSeconds(5), "the error");
      assertThat(out.errors().getFirst().what()).isEqualTo("alpha has nothing that takes 'invite'");
    }
  }

  @Test
  void bridgeStatusSaysUpAndDown() throws Exception {
    try (TwoServers s = new TwoServers(dir)) {
      s.beta.status("b-status", new BridgeStatus.Config("to-alpha"));
      s.pairAndStart();
      await(() -> s.beta.statuses().stream().anyMatch(a -> state(a.message()).equals("up")),
          Duration.ofSeconds(5), "up");
      Message up = s.beta.statuses().stream().filter(a -> state(a.message()).equals("up"))
          .findFirst().orElseThrow().message();
      assertThat(up.payload().get("otherSide").get("name").asString()).isEqualTo("alpha");
      assertThat(up.payload().get("otherSide").get("kind").asString()).isEqualTo("server");
      assertThat(up.payload().get("otherSide").get("id").asString())
          .isEqualTo(s.alpha.serverId());
      s.alpha.stop();
      await(() -> state(s.beta.statuses().getLast().message()).equals("down"),
          Duration.ofSeconds(10), "down");
      // the line is written after the state is sent to Bridge Status nodes
      await(() -> String.valueOf(s.beta.statusText("to-alpha")).startsWith("alpha offline for"),
          Duration.ofSeconds(5), "the line says alpha is offline; it says '"
              + s.beta.statusText("to-alpha") + "'");
    }
  }

  @Test
  void dropDownsOfferWhatTheOtherSideTakesAndTheLastListWhenItIsOffline() throws Exception {
    try (TwoServers s = new TwoServers(dir)) {
      s.alpha.in("a-in", new BridgeIn.Config("to-beta", "orders", "Takes an order", null, null),
          (m, r) -> {});
      s.pairAndStart();
      await(() -> !TwoServers.side(s.beta, "to-alpha").choices("to").isEmpty(), Duration.ofSeconds(5),
          "choices");
      assertThat(s.beta.side("to-alpha").choices("to").getFirst().description())
          .isEqualTo("Takes an order (answers)");
      s.alpha.stop();
      s.beta.stop();
      s.beta.start();
      assertThat(s.beta.side("to-alpha").isUp()).isFalse();
      assertThat(s.beta.side("to-alpha").choices("to")).extracting(c -> c.value())
          .containsExactly("orders");
    }
  }

  static String state(Message m) {
    return m.payload().get("state").asString();
  }

  static List<Integer> numbers(List<com.modcron.nodes.bridge.standin.StandInServer.Arrived> list) {
    return list.stream().map(a -> a.message().payload().get("n").asInt()).toList();
  }

  static List<Integer> range(int n) {
    return java.util.stream.IntStream.range(0, n).boxed().toList();
  }

  @Test
  void carriedHopsKeepTheServerOrAppTheyWereMadeOn() {
    Instant at = Instant.parse("2000-01-01T00:00:00Z");
    List<Hop> way = List.of(
        // brought in from an app, then from a third server, as the arrival writes them
        new Hop("event signup", "event signup", "app", "", at, null, Set.of(), 5, Map.of(), null,
            "app-1", "shop app"),
        new Hop("s-out", "s-out", "server", "", at, null, Set.of(), 5, Map.of(), null,
            "third", "south"),
        // made here: this server's id, or none (a hop made before Node API 0.10)
        new Hop("in", "in", "bridge-in", "out", at, null, Set.of(), 5, Map.of(), null,
            "here", "north"),
        new Hop("p", "p", "pass", "out", at, null, Set.of(), 5, Map.of()));
    StandInMessage m = new StandInMessage("m-1", null, "t-1", json("{}"), Set.of(), 5, Map.of(),
        null, way, null, 0);
    assertThat(Carrying.history(m, "here", "north")).containsExactly(
        new Frame.Hop("app-1", "shop app", Frame.Kind.APP, "event signup", at),
        new Frame.Hop("third", "south", Frame.Kind.SERVER, "s-out", at),
        new Frame.Hop("here", "north", Frame.Kind.SERVER, "in", at),
        new Frame.Hop("here", "north", Frame.Kind.SERVER, "p", at));
  }
}
