// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.bridge;

import static com.modcron.nodes.bridge.TwoServers.json;
import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assumptions.assumeTrue;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.catchThrowableOfType;

import com.modcron.bridge.protocol.Frame;
import com.modcron.bridge.protocol.session.Dialler;
import com.modcron.node.HeldCaller;
import com.modcron.node.Incoming;
import com.modcron.node.Logger;
import com.modcron.node.Member;
import com.modcron.node.Members;
import com.modcron.node.MemoryLease;
import com.modcron.node.Message;
import com.modcron.node.NodeError;
import com.modcron.node.NodeMemory;
import com.modcron.node.Overloaded;
import com.modcron.node.OwnSecrets;
import com.modcron.node.TriggerDisabled;
import com.modcron.nodes.bridge.side.Answering;
import com.modcron.nodes.bridge.side.Arrival;
import com.modcron.nodes.bridge.side.Attached;
import com.modcron.nodes.bridge.side.ArrivalDetails;
import com.modcron.nodes.bridge.side.NotTaken;
import com.modcron.nodes.bridge.side.Taker;
import com.modcron.nodes.bridge.standin.OlderServer;
import com.modcron.nodes.bridge.standin.SayingNever;
import com.modcron.nodes.bridge.standin.StandInMessage;
import java.nio.file.Path;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import tools.jackson.databind.JsonNode;

/**
 * What the other side is told when the flow does not take a message is the plugin's own words,
 * never the engine's: those name the server's sizes. The engine's words go to the server's log.
 */
class AckWordsTest {
  /** In every refusal the engine makes here: never to be seen by the other side. */
  private static final String ENGINE = "ENGINE-WORDS heap 512 MB, inboxes 139 MB";

  @TempDir Path dir;
  private final List<String> logged = new CopyOnWriteArrayList<>();
  private volatile Exception thrown;
  private volatile RuntimeException makingFails;
  /** What the server's working memory throws when asked for room, or null for none counted. */
  private volatile Overloaded memoryRefuses;

  private final class Engine implements EngineSideHost.View {
    @Override public String serviceName() { return "to-alpha"; }
    @Override public Members members() {
      return new Members() {
        @Override public long generation() { return 0; }
        @Override public List<Member> all() { return List.of(new FilesIn()); }
      };
    }
    @Override public Logger log() {
      return new Logger() {
        @Override public void debug(String message) { logged.add(message); }
        @Override public void info(String message) { logged.add(message); }
        @Override public void warn(String message) { logged.add(message); }
        @Override public void error(String message, Throwable cause) { logged.add(message); }
      };
    }
    @Override public NodeMemory memory() {
      Overloaded refuses = memoryRefuses;
      if (refuses == null) {
        return NodeMemory.UNCOUNTED;
      }
      return new NodeMemory() {
        @Override public MemoryLease reserve(long bytes) throws Overloaded { throw refuses; }
        @Override public MemoryLease reserve(long bytes, Duration wait) throws Overloaded {
          throw refuses;
        }
      };
    }
    @Override public void statusText(String words) {}
    @Override public String serverId() { return "beta-id"; }
    @Override public String serverName() { return "beta"; }
    @Override public Message newMessage(Incoming incoming) {
      RuntimeException fails = makingFails;
      if (fails != null) {
        throw fails;
      }
      return new StandInMessage("m", null, incoming.traceId(), incoming.payload(), incoming.tags(),
          incoming.priority(), Map.of(), null, incoming.history(), null, 0);
    }
    @Override public OwnSecrets ownSecrets() {
      return new OwnSecrets() {
        @Override public Optional<String> get(String name) { return Optional.empty(); }
        @Override public void put(String name, String value) {}
        @Override public boolean delete(String name) { return false; }
        @Override public List<String> names() { return List.of(); }
      };
    }
    @Override public Path pluginData() { return dir; }
    @Override public Dialler dialler() { return Dialler.jdk(); }
  }

  /** A Bridge In member named 'files' whose emit fails as {@link #thrown} says. */
  private final class FilesIn implements Member {
    @Override public String nodeId() { return "in1"; }
    @Override public String name() { return "files in"; }
    @Override public String namespaceId() { return "ns"; }
    @Override public String flowName() { return "flow-b"; }
    @Override public String type() { return "bridge-in"; }
    @Override public boolean enabled() { return true; }
    @Override public JsonNode shown() { return json("{\"name\": \"files\"}"); }
    @Override public void serve(JsonNode request, Duration deadline, HeldCaller caller) {}
    @Override public void call(Message message, Duration deadline, HeldCaller caller) {
      // the engine ends the held call before the flow answers it
      var _ = caller.gone(ENGINE + ": the server is stopping");
    }
    @Override public void emit(Message message) throws NodeError {
      Exception e = thrown;
      if (e instanceof NodeError n) {
        throw n;
      }
      if (e instanceof RuntimeException r) {
        throw r;
      }
    }
  }

  private NotTaken notTaken() {
    EngineSideHost host = new EngineSideHost(new Engine());
    Taker taker = new Taker("in1", "files", "", null, true, ArrivalDetails.NONE);
    Arrival arrival = new Arrival(UUID.randomUUID(), "files", json("{\"n\": 1}"), Map.of(), 5,
        "t", List.of(), List.of(), null, 0);
    return catchThrowableOfType(NotTaken.class, () -> host.hand(taker, arrival, null, null));
  }

  private void toldInOwnWords(Frame.Result result, String words) {
    logged.clear();
    NotTaken no = notTaken();
    assertThat(no).as("not taken").isNotNull();
    assertThat(no.result()).isEqualTo(result);
    assertThat(no.getMessage()).isEqualTo(words).doesNotContain("ENGINE").doesNotContain("512");
    assertThat(logged).as("the engine's words in the server's log")
        .anyMatch(l -> l.contains(ENGINE));
  }

  /**
   * An attachment that arrives with no working memory held for it is copied, its memory reserved
   * first: a server that can never give it is told too large in the plugin's words, one that has
   * no room now busy.
   */
  @Test
  void attachmentsNeverRoomInTheServersWords() {
    assumeTrue(OlderServer.refusalSaysNeverOnlyInWords(), "an older server's refusal");
    memoryRefuses = new Overloaded(ENGINE + ": more than this server can ever give one node");
    toldInOwnWordsOfAnAttachment(Frame.Result.TOO_LARGE, "Too large for this server: it will"
        + " never be taken. Its attachment would need about 2 MB of working memory, more than"
        + " this server can ever give. Send smaller attachments, or split them over several"
        + " messages");
  }

  @Test
  void attachmentsNeverRoomSaidByTheServer() {
    memoryRefuses = new SayingNever(ENGINE, true);
    toldInOwnWordsOfAnAttachment(Frame.Result.TOO_LARGE, "Too large for this server: it will"
        + " never be taken. Its attachment would need about 2 MB of working memory, more than"
        + " this server can ever give. Send smaller attachments, or split them over several"
        + " messages");
  }

  @Test
  void attachmentsNoRoomNow() {
    memoryRefuses = new SayingNever(ENGINE + ": others hold it", false);
    toldInOwnWordsOfAnAttachment(Frame.Result.BUSY,
        "No room now for its attachments (2 MB): it is kept and sent again later");
  }

  /** Two attachments the server can never hold: the words say them both. */
  @Test
  void attachmentsNeverRoomForTwoSaysThemBoth() {
    memoryRefuses = new SayingNever(ENGINE, true);
    toldInOwnWordsOfAttachments(Frame.Result.TOO_LARGE, "Too large for this server: it will"
        + " never be taken. Its attachments would need about 2 MB of working memory, more than"
        + " this server can ever give. Send smaller attachments, or split them over several"
        + " messages", 2);
  }

  private void toldInOwnWordsOfAnAttachment(Frame.Result result, String words) {
    toldInOwnWordsOfAttachments(result, words, 1);
  }

  /** Attachments of 2 MB in all, {@code count} of them, that arrive with no memory held. */
  private void toldInOwnWordsOfAttachments(Frame.Result result, String words, int count) {
    logged.clear();
    EngineSideHost host = new EngineSideHost(new Engine());
    Taker taker = new Taker("in1", "files", "", null, true, ArrivalDetails.NONE);
    List<Attached> files = new java.util.ArrayList<>();
    for (int i = 0; i < count; i++) {
      files.add(new Attached("f" + i + ".bin", "application/octet-stream",
          java.nio.ByteBuffer.wrap(new byte[(2 << 20) / count])));
    }
    Arrival arrival = new Arrival(UUID.randomUUID(), "files", json("{\"n\": 1}"), Map.of(), 5,
        "t", List.of(), files, null, 0);
    NotTaken no = catchThrowableOfType(NotTaken.class, () -> host.hand(taker, arrival, null, null));
    assertThat(no).as("not taken").isNotNull();
    assertThat(no.result()).isEqualTo(result);
    assertThat(no.getMessage()).isEqualTo(words).doesNotContain("ENGINE");
    assertThat(logged).as("the engine's words in the server's log")
        .anyMatch(l -> l.contains(ENGINE));
  }

  @Test
  void noRoomNow() {
    thrown = new Overloaded(ENGINE + ": the inbox of write is closed for want of memory");
    toldInOwnWords(Frame.Result.BUSY,
        "No room now in the flow of 'files': it is kept and sent again later");
  }

  @Test
  void neverInTheServersWords() {
    assumeTrue(OlderServer.refusalSaysNeverOnlyInWords(), "an older server's refusal");
    thrown = new Overloaded(ENGINE + ": more than this server can ever give one node");
    toldInOwnWords(Frame.Result.TOO_LARGE,
        "Too large for the flow of 'files': it will never be taken");
  }

  @Test
  void neverSaidByTheServer() {
    thrown = new SayingNever(ENGINE, true);
    toldInOwnWords(Frame.Result.TOO_LARGE,
        "Too large for the flow of 'files': it will never be taken");
  }

  @Test
  void switchedOffOrStopping() {
    thrown = new TriggerDisabled(ENGINE + ": switched off");
    toldInOwnWords(Frame.Result.BUSY,
        "'files' does not take messages now: it is kept and sent again later");
  }

  @Test
  void refusedByTheFlow() {
    thrown = new NodeError(ENGINE + ": refused");
    toldInOwnWords(Frame.Result.REFUSED, "Refused by the flow of 'files'");
  }

  /** Bridge In's own refusal of a call with nothing on its reply connector is told as it is. */
  @Test
  void nothingOnTheReplyConnectorInBridgeInsOwnWords() {
    thrown = new NodeError(BridgeIn.noReplyConnected("files"));
    NotTaken no = notTaken();
    assertThat(no.result()).isEqualTo(Frame.Result.REFUSED);
    assertThat(no.getMessage()).isEqualTo(BridgeIn.noReplyConnected("files"));
  }

  /** A call the engine ends unanswered: the other side is told the plugin's words. */
  @Test
  void aCallEndedUnansweredInOwnWords() {
    logged.clear();
    List<String> told = new CopyOnWriteArrayList<>();
    Answering answering = new Answering() {
      @Override
      public void answer(JsonNode payload, Map<String, String> tags, List<Attached> attachments) {
        told.add("answered");
      }

      @Override
      public void error(String words) {
        told.add(words);
      }
    };
    EngineSideHost host = new EngineSideHost(new Engine());
    Taker taker = new Taker("in1", "files", "", null, true, ArrivalDetails.NONE);
    Arrival arrival = new Arrival(UUID.randomUUID(), "files", json("{\"n\": 1}"), Map.of(), 5,
        "t", List.of(), List.of(), null, 0);
    assertThatCode(() -> host.hand(taker, arrival, Duration.ofSeconds(5), answering))
        .doesNotThrowAnyException();
    assertThat(told).containsExactly("The call ended on the other server before it was answered:"
        + " it may have been carried out, so check before sending it again");
    assertThat(logged).as("the engine's words in the server's log")
        .anyMatch(l -> l.contains(ENGINE) && l.contains("'files'"));
  }

  @Test
  void notMadeIntoAMessage() {
    makingFails = new IllegalArgumentException(ENGINE + ": a payload it cannot hold");
    toldInOwnWords(Frame.Result.REFUSED, "Refused: this server cannot read it as a message");
  }

  @Test
  void noRoomForAttachmentsSaysTheirSizeOnly() {
    assertThat(NotTaken.noRoomForAttachments(10L << 20))
        .isEqualTo("No room now for its attachments (10 MB): it is kept and sent again later");
  }
}
