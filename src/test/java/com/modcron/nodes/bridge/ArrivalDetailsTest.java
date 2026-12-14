// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.bridge;

import static com.modcron.nodes.bridge.TwoServers.await;
import static com.modcron.nodes.bridge.TwoServers.json;
import static org.assertj.core.api.Assertions.assertThat;

import com.modcron.node.Message;
import com.modcron.nodes.bridge.standin.StandInNode;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.node.ObjectNode;

/** Bridge In's Arrival details, and the {@code $bridge} key Bridge Out and Bridge Call remove. */
class ArrivalDetailsTest {
  @TempDir Path dir;

  private static final List<String> PAYLOADS = List.of(
      "{\"n\": 1, \"nested\": {\"$bridge\": \"mine\"}}", "\"some text\"", "[1, 2, 3]", "42", "null");

  /** What arrived at alpha's Bridge In for one payload sent from beta, and the message sent. */
  private record Arrived(JsonNode payload, Message sent) {}

  private Arrived arrive(String setting, String payload, boolean call) throws Exception {
    try (TwoServers s = new TwoServers(java.nio.file.Files.createTempDirectory(dir, "t"))) {
      s.alpha.in("a-in", new BridgeIn.Config("to-beta", "orders", null, null, setting),
          (m, reply) -> reply.answer(m.withPayload(json("\"answered\""))));
      StandInNode<?> out = call
          ? s.beta.call("b-call",
              new BridgeCall.Config("to-alpha", "orders", null, null, Duration.ofSeconds(10)))
          : s.beta.out("b-out", new BridgeOut.Config("to-alpha", "orders", null, null));
      s.pairAndStart();
      Message sent = out.send(json(payload));
      await(() -> s.alpha.arrived().size() == 1, Duration.ofSeconds(10), "the message");
      if (call) {
        await(() -> out.out().size() == 1, Duration.ofSeconds(10), "the answer");
        // an answer to a call is unchanged: what the flow answered, nothing added
        assertThat(out.out().getFirst().message().payload()).isEqualTo(json("\"answered\""));
      }
      JsonNode got = s.alpha.arrived().getFirst().message().payload();
      String wireId = Carrying.wireId(s.beta.serverId(), "to-alpha", sent.id()).toString();
      Instant before = Instant.now();
      checkDetails(got, setting, payload, call, wireId, before);
      return new Arrived(got, sent);
    }
  }

  /** Checks the exact JSON that left Bridge In. */
  private static void checkDetails(JsonNode got, String setting, String payload, boolean call,
      String wireId, Instant now) {
    JsonNode sent = json(payload);
    ObjectNode details = null;
    if ("wrapped".equals(setting)) {
      details = (ObjectNode) got;
    } else if ("in-bridge".equals(setting) && sent.isObject()) {
      assertThat(got.has("$bridge")).as("the key is added to an object").isTrue();
      details = (ObjectNode) got.get("$bridge");
    }
    if (details == null) {
      // none, or in $bridge with a payload that is not an object: exactly as sent
      assertThat(got).isEqualTo(sent);
      return;
    }
    Instant at = Instant.parse(details.get("at").asString());
    assertThat(details.get("at").asString()).endsWith("Z");
    assertThat(at).isBefore(now.plusSeconds(1)).isAfter(now.minusSeconds(60));
    ObjectNode expected = (ObjectNode) json("{\"name\": \"orders\", \"pairing\": \"to-beta\","
        + " \"from\": {\"kind\": \"server\", \"name\": \"beta\"}, \"call\": " + call
        + ", \"id\": \"" + wireId + "\", \"at\": \"" + details.get("at").asString() + "\"}");
    if ("wrapped".equals(setting)) {
      expected.set("payload", sent);
      assertThat(got).isEqualTo(expected);
      assertThat(names(got)).containsExactly("name", "pairing", "from", "call", "id", "at",
          "payload");
    } else {
      assertThat(got.get("$bridge")).isEqualTo(expected);
      assertThat(names(got.get("$bridge"))).containsExactly("name", "pairing", "from", "call",
          "id", "at");
      ObjectNode rest = ((ObjectNode) got).deepCopy();
      rest.remove("$bridge");
      assertThat(rest).isEqualTo(sent);
    }
  }

  private static List<String> names(JsonNode node) {
    return new ArrayList<>(node.propertyNames());
  }

  private void allPayloads(String setting, boolean call) throws Exception {
    for (String payload : PAYLOADS) {
      arrive(setting, payload, call);
    }
  }

  @Test
  void noneLeavesEveryPayloadAsSentForASend() throws Exception {
    allPayloads("none", false);
  }

  @Test
  void noneLeavesEveryPayloadAsSentForACall() throws Exception {
    allPayloads("none", true);
  }

  @Test
  void inBridgeAddsTheKeyToAnObjectOnASend() throws Exception {
    allPayloads("in-bridge", false);
  }

  @Test
  void inBridgeAddsTheKeyToAnObjectOnACall() throws Exception {
    allPayloads("in-bridge", true);
  }

  @Test
  void wrappedPutsEveryPayloadUnderPayloadOnASend() throws Exception {
    allPayloads("wrapped", false);
  }

  @Test
  void wrappedPutsEveryPayloadUnderPayloadOnACall() throws Exception {
    allPayloads("wrapped", true);
  }

  @Test
  void aSavedConfigWithoutTheFieldMeansNone() throws Exception {
    BridgeIn.Config saved = TwoServers.JSON.readValue(
        "{\"pairing\": \"to-beta\", \"name\": \"orders\"}", BridgeIn.Config.class);
    assertThat(saved.arrivalDetails()).isNull();
    try (TwoServers s = new TwoServers(dir)) {
      s.alpha.in("a-in", saved, (m, reply) -> {});
      StandInNode<?> out = s.beta.out("b-out",
          new BridgeOut.Config("to-alpha", "orders", null, null));
      s.pairAndStart();
      out.send(json("{\"n\": 1}"));
      await(() -> s.alpha.arrived().size() == 1, Duration.ofSeconds(10), "the message");
      assertThat(s.alpha.arrived().getFirst().message().payload()).isEqualTo(json("{\"n\": 1}"));
    }
  }

  @Test
  void theChoicesSaveFixedValuesAndShowTheirWords() throws Exception {
    var choices = new BridgeIn().options(BridgeIn.ARRIVAL_DETAILS, null, null);
    assertThat(choices).extracting(com.modcron.node.Choice::value)
        .containsExactly("none", "in-bridge", "wrapped");
    assertThat(choices).extracting(com.modcron.node.Choice::label)
        .containsExactly("None", "In $bridge", "Wrapped");
  }

  @Test
  void anUnknownOrBlankSettingMeansNone() throws Exception {
    assertThat(com.modcron.nodes.bridge.side.ArrivalDetails.of("")).isEqualTo(
        com.modcron.nodes.bridge.side.ArrivalDetails.NONE);
    assertThat(com.modcron.nodes.bridge.side.ArrivalDetails.of("something")).isEqualTo(
        com.modcron.nodes.bridge.side.ArrivalDetails.NONE);
  }

  /** What arrives at alpha (setting none) for a payload sent by Bridge Out or Bridge Call. */
  private JsonNode sentThrough(boolean call, String payload) throws Exception {
    try (TwoServers s = new TwoServers(java.nio.file.Files.createTempDirectory(dir, "t"))) {
      s.alpha.in("a-in", new BridgeIn.Config("to-beta", "orders", null, null, "none"),
          (m, reply) -> reply.answer(m));
      StandInNode<?> out = call
          ? s.beta.call("b-call",
              new BridgeCall.Config("to-alpha", "orders", null, null, Duration.ofSeconds(10)))
          : s.beta.out("b-out", new BridgeOut.Config("to-alpha", "orders", null, null));
      s.pairAndStart();
      Message sent = out.send(json(payload));
      await(() -> s.alpha.arrived().size() == 1, Duration.ofSeconds(10), "the message");
      // the message in the sender's own hands is not changed either
      assertThat(sent.payload()).isEqualTo(json(payload));
      return s.alpha.arrived().getFirst().message().payload();
    }
  }

  @Test
  void bridgeOutRemovesATopLevelDollarBridge() throws Exception {
    assertThat(sentThrough(false, "{\"$bridge\": {\"name\": \"x\"}, \"n\": 1}"))
        .isEqualTo(json("{\"n\": 1}"));
  }

  @Test
  void bridgeCallRemovesATopLevelDollarBridge() throws Exception {
    assertThat(sentThrough(true, "{\"$bridge\": {\"name\": \"x\"}, \"n\": 1}"))
        .isEqualTo(json("{\"n\": 1}"));
  }

  @Test
  void aNestedDollarBridgeIsKept() throws Exception {
    String nested = "{\"n\": 1, \"inner\": {\"$bridge\": 1}, \"list\": [{\"$bridge\": 2}]}";
    assertThat(sentThrough(false, nested)).isEqualTo(json(nested));
    assertThat(sentThrough(true, nested)).isEqualTo(json(nested));
  }

  @Test
  void aPayloadThatIsNotAnObjectIsNotTouched() throws Exception {
    for (String payload : List.of("\"$bridge\"", "[{\"$bridge\": 1}]", "7", "null")) {
      assertThat(sentThrough(false, payload)).isEqualTo(json(payload));
      assertThat(sentThrough(true, payload)).isEqualTo(json(payload));
    }
  }

  @Test
  void whatArrivesInDollarBridgeIsNotSentBackWhenPassedOnToBridgeOut() throws Exception {
    // Bridge In adds the key, a flow passes the message on, Bridge Out removes it
    try (TwoServers s = new TwoServers(dir)) {
      StandInNode<?> back = s.alpha.out("a-out",
          new BridgeOut.Config("to-beta", "echo", null, null));
      s.alpha.in("a-in", new BridgeIn.Config("to-beta", "orders", null, null, "in-bridge"),
          (m, reply) -> back.deliver(m));
      s.beta.in("b-in", new BridgeIn.Config("to-alpha", "echo", null, null, "none"),
          (m, reply) -> {});
      StandInNode<?> out = s.beta.out("b-out",
          new BridgeOut.Config("to-alpha", "orders", null, null));
      s.pairAndStart();
      out.send(json("{\"n\": 1}"));
      await(() -> s.beta.arrived().size() == 1, Duration.ofSeconds(10), "the echo");
      assertThat(s.beta.arrived().getFirst().message().payload()).isEqualTo(json("{\"n\": 1}"));
    }
  }
}
