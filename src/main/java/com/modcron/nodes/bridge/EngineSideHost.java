// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.bridge;

import com.modcron.node.Logger;
import com.modcron.node.Member;
import com.modcron.node.Members;
import com.modcron.node.NodeMemory;
import com.modcron.node.OwnSecrets;
import com.modcron.nodes.bridge.side.Answering;
import com.modcron.nodes.bridge.side.Arrival;
import com.modcron.nodes.bridge.side.NotTaken;
import com.modcron.nodes.bridge.side.SideHost;
import com.modcron.nodes.bridge.side.Status;
import com.modcron.nodes.bridge.side.Taker;
import java.nio.file.Path;
import java.time.Duration;
import java.util.List;
import tools.jackson.databind.JsonNode;

/**
 * What the engine gives a running pairing, from its endpoint's or its link's host: the members,
 * the log, working memory and the status line. The pieces of Node API 0.10 still to come say so in
 * words when used: the server id and name, {@code newMessage(Incoming)} with {@code member.emit},
 * {@code Member.offerAgain()}, and the service host's own secrets and data folder.
 */
final class EngineSideHost implements SideHost {
  /** The parts of an endpoint's or a link's host a pairing uses. */
  interface View {
    String serviceName();

    Members members();

    Logger log();

    NodeMemory memory();

    void statusText(String text);
  }

  /**
   * {@return an endpoint's host, as a pairing sees it}
   *
   * @param host the endpoint's host
   */
  static View of(com.modcron.node.EndpointHost<BridgePairing> host) {
    return new View() {
      @Override
      public String serviceName() {
        return host.serviceName();
      }

      @Override
      public Members members() {
        return host.members();
      }

      @Override
      public Logger log() {
        return host.log();
      }

      @Override
      public NodeMemory memory() {
        return host.memory();
      }

      @Override
      public void statusText(String text) {
        host.statusText(text);
      }
    };
  }

  /**
   * {@return a link's host, as a pairing sees it}
   *
   * @param host the link's host
   */
  static View of(com.modcron.node.LinkHost<BridgePairing> host) {
    return new View() {
      @Override
      public String serviceName() {
        return host.serviceName();
      }

      @Override
      public Members members() {
        return host.members();
      }

      @Override
      public Logger log() {
        return host.log();
      }

      @Override
      public NodeMemory memory() {
        return host.memory();
      }

      @Override
      public void statusText(String text) {
        host.statusText(text);
      }
    };
  }

  /**
   * {@return a running side's state and counts, for the services' status, or null}
   *
   * @param side the side, or null
   */
  static com.modcron.node.ServiceState state(com.modcron.nodes.bridge.side.Side side) {
    if (side == null) {
      return null;
    }
    Status status = side.status();
    return new com.modcron.node.ServiceState(status.state().word(), status.since(),
        side.counts());
  }

  private final View view;

  EngineSideHost(View view) {
    this.view = view;
  }

  private static UnsupportedOperationException notYet(String piece) {
    return new UnsupportedOperationException("This server does not give a pairing " + piece
        + " yet (Node API 0.10)");
  }

  @Override
  public String serverId() {
    throw notYet("the server's id");
  }

  @Override
  public String serverName() {
    throw notYet("the server's name");
  }

  @Override
  public String pairingName() {
    return view.serviceName();
  }

  @Override
  public List<Taker> takers() {
    return view.members().all().stream().filter(m -> "bridge-in".equals(m.type()))
        .map(EngineSideHost::taker).toList();
  }

  private static Taker taker(Member member) {
    JsonNode shown = member.shown();
    JsonNode example = shown.path("example");
    return new Taker(member.nodeId(), shown.path("name").asString("").strip(),
        shown.path("description").asString(""), example.isMissingNode() ? null : example,
        member.enabled());
  }

  @Override
  public void hand(Taker taker, Arrival arrival, Duration deadline, Answering answering)
      throws NotTaken {
    throw notYet("messages that keep the trace and history they came with");
  }

  @Override
  public void offerAgain(String memberId) {
    throw notYet("a way to offer a node's handed-back messages again");
  }

  @Override
  public List<String> senders() {
    return ofTypes(List.of("bridge-out", "bridge-call"));
  }

  @Override
  public List<String> watchers() {
    return ofTypes(List.of("bridge-status"));
  }

  private List<String> ofTypes(List<String> types) {
    return view.members().processing().stream().filter(m -> types.contains(m.type()))
        .map(Member::nodeId).toList();
  }

  @Override
  public void emitStatus(String memberId, Status status) {
    throw notYet("a way to send from a member trigger");
  }

  @Override
  public void statusText(String text) {
    view.statusText(text);
  }

  @Override
  public OwnSecrets secrets() {
    throw notYet("own secrets");
  }

  @Override
  public Path data() {
    throw notYet("a data folder");
  }

  @Override
  public NodeMemory memory() {
    return view.memory();
  }

  @Override
  public Logger log() {
    return view.log();
  }
}
