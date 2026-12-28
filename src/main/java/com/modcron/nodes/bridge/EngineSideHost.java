// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.bridge;

import com.modcron.bridge.protocol.Frame;
import com.modcron.node.Hop;
import com.modcron.node.Incoming;
import com.modcron.node.Logger;
import com.modcron.node.MemoryLease;
import com.modcron.node.MemberGone;
import com.modcron.node.Message;
import com.modcron.node.NodeError;
import com.modcron.node.TriggerDisabled;
import com.modcron.nodes.bridge.side.Attached;
import java.util.ArrayList;
import java.util.Map;
import java.util.Set;
import com.modcron.node.Member;
import com.modcron.node.Members;
import com.modcron.node.NodeMemory;
import com.modcron.node.OwnSecrets;
import com.modcron.node.Overloaded;
import com.modcron.nodes.bridge.side.Answering;
import com.modcron.nodes.bridge.side.Arrival;
import com.modcron.nodes.bridge.side.ArrivalDetails;
import com.modcron.nodes.bridge.side.Never;
import com.modcron.nodes.bridge.side.NotTaken;
import com.modcron.nodes.bridge.side.Sizes;
import com.modcron.nodes.bridge.side.SideHost;
import com.modcron.nodes.bridge.side.Status;
import com.modcron.nodes.bridge.side.StatusRefused;
import com.modcron.nodes.bridge.side.Taker;
import java.nio.file.Path;
import java.time.Duration;
import java.util.List;
import tools.jackson.databind.JsonNode;

/**
 * What the engine gives a running pairing, from its endpoint's or its link's host.
 */
final class EngineSideHost implements SideHost {
  /** The parts of an endpoint's or a link's host a pairing uses. */
  interface View {
    String serviceName();

    Members members();

    Logger log();

    NodeMemory memory();

    void statusText(String text);

    String serverId();

    String serverName();

    Message newMessage(Incoming incoming);

    OwnSecrets ownSecrets() throws NodeError;

    Path pluginData() throws NodeError;

    /** {@return the engine's dialler, or the JDK's for a listening side, which dials nothing} */
    com.modcron.bridge.protocol.session.Dialler dialler();
  }

  /**
   * {@return an endpoint's host, as a pairing sees it}
   *
   * @param host the endpoint's host
   */
  static View of(com.modcron.node.EndpointHost<BridgePairing> host) {
    return new View() {
      @Override
      public com.modcron.bridge.protocol.session.Dialler dialler() {
        return com.modcron.bridge.protocol.session.Dialler.jdk();
      }

      @Override
      public String serverId() {
        return host.serverId();
      }

      @Override
      public String serverName() {
        return host.serverName();
      }

      @Override
      public Message newMessage(Incoming incoming) {
        return host.newMessage(incoming);
      }

      @Override
      public OwnSecrets ownSecrets() throws NodeError {
        return host.ownSecrets();
      }

      @Override
      public Path pluginData() throws NodeError {
        return host.pluginData();
      }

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
      public com.modcron.bridge.protocol.session.Dialler dialler() {
        return new EngineDialler(host.webSocket());
      }

      @Override
      public String serverId() {
        return host.serverId();
      }

      @Override
      public String serverName() {
        return host.serverName();
      }

      @Override
      public Message newMessage(Incoming incoming) {
        return host.newMessage(incoming);
      }

      @Override
      public OwnSecrets ownSecrets() throws NodeError {
        return host.ownSecrets();
      }

      @Override
      public Path pluginData() throws NodeError {
        return host.pluginData();
      }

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
  private final java.util.function.Supplier<BridgePairing> settings;

  EngineSideHost(View view) {
    this(view, null);
  }

  /**
   * @param view what the engine gives the pairing
   * @param settings the service's settings as they are now, read afresh each time; null for a
   *     listening pairing
   */
  EngineSideHost(View view, java.util.function.Supplier<BridgePairing> settings) {
    this.view = view;
    this.settings = settings;
  }

  @Override
  public String pastedCodeNow() {
    if (settings == null) {
      return null;
    }
    BridgePairing now = settings.get();
    return now == null ? null : now.pairingCode();
  }

  @Override
  public String serverId() {
    return view.serverId();
  }

  @Override
  public String serverName() {
    String name = view.serverName();
    return name == null || name.isBlank() ? view.serverId() : name;
  }

  @Override
  public String pairingName() {
    return view.serviceName();
  }

  @Override
  public long membersGeneration() {
    return view.members().generation();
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
        member.enabled(), ArrivalDetails.of(shown.path("arrivalDetails").asString("")));
  }

  @Override
  public void hand(Taker taker, Arrival arrival, Duration deadline, Answering answering)
      throws NotTaken {
    // The other side is told this plugin's own words, never the engine's: those name the
    // server's sizes. The engine's words go to the server's log.
    String name = "'" + taker.name() + "'";
    Member member = view.members().all().stream()
        .filter(m -> m.nodeId().equals(taker.memberId())).findFirst()
        .orElseThrow(() -> new NotTaken(Frame.Result.BUSY, name
            + " is being deployed again: it is kept and sent again later"));
    Message message;
    Attachments.Names names = Attachments.names(
        arrival.attachments().stream().map(Attached::name).toList(), Set.of());
    try {
      message = view.newMessage(incoming(arrival));
      for (int i = 0; i < names.each().size(); i++) {
        message = attach(message, names.each().get(i), arrival.attachments().get(i), arrival);
      }
    } catch (IllegalArgumentException e) {
      logNotTaken(arrival, name, e);
      throw new NotTaken(Frame.Result.REFUSED, "Refused: this server cannot read it as a"
          + " message");
    }
    try {
      if (answering == null) {
        member.emit(message);
      } else {
        member.call(message, deadline, new AnsweringCaller(answering,
            why -> view.log().info("Bridge In " + name + " did not answer a call from the"
                + " other side: " + why)));
      }
    } catch (MemberGone e) {
      throw new NotTaken(Frame.Result.BUSY, name
          + " is being deployed again: it is kept and sent again later");
    } catch (TriggerDisabled e) {
      logNotTaken(arrival, name, e);
      if (e instanceof Overloaded o && Never.said(o)) {
        // more than the server can ever take: the other side gives it up, never sends it again
        throw new NotTaken(Frame.Result.TOO_LARGE, "Too large for the flow of " + name
            + ": it will never be taken");
      }
      long share = view.memory().share();
      if (e instanceof Overloaded && share > 0 && arrival.counted() > share) {
        // counted larger than all the inboxes can hold together: no inbox can ever take it,
        // though the engine says only "not now"
        throw new NotTaken(Frame.Result.TOO_LARGE, Never.TOO_LARGE + "It needs about "
            + Sizes.mb(arrival.counted()) + " of working memory, more than all the inboxes may"
            + " hold in memory");
      }
      throw new NotTaken(Frame.Result.BUSY, e instanceof Overloaded
          ? "No room now in the flow of " + name + ": it is kept and sent again later"
          // switched off, or the server stopping
          : name + " does not take messages now: it is kept and sent again later");
    } catch (NodeError e) {
      String own = BridgeIn.noReplyConnected(taker.name());
      if (own.equals(e.getMessage())) {
        // Bridge In's own words (nothing on its reply connector), not the engine's: told as is
        throw new NotTaken(Frame.Result.REFUSED, own);
      }
      logNotTaken(arrival, name, e);
      throw new NotTaken(Frame.Result.REFUSED, "Refused by the flow of " + name);
    }
    // only once taken: one that is sent again later is not said again each time
    if (names.changed() != null) {
      view.log().info("Message " + message.id() + " " + names.changed());
    }
  }

  private void logNotTaken(Arrival arrival, String name, Exception e) {
    view.log().info("Bridge In " + name + " did not take message " + arrival.id() + ": "
        + e.getMessage());
  }

  /**
   * Puts an attachment that arrived on the message as it was received: the array leaves the lease
   * it is counted in and the message is counted from then on, never a second copy. Only an
   * attachment with no lease to come from (none arrives so) is copied, its memory reserved first.
   */
  private Message attach(Message message, String name, Attached a, Arrival arrival)
      throws NotTaken {
    MemoryLease lease = arrival.lease();
    byte[] received = a.receivedArray();
    if (received != null && received.length == 0) {
      return message.withAttachment(name, a.contentType(), received);
    }
    if (received != null && lease != null && lease.bytes() >= received.length) {
      return Attachments.attach(message, lease, name, a.contentType(), received);
    }
    try (MemoryLease own = view.memory().reserve(a.size())) {
      byte[] bytes = new byte[Math.toIntExact(a.size())];
      a.data().get(bytes);
      return Attachments.attach(message, own, name, a.contentType(), bytes);
    } catch (Overloaded e) {
      long bytes = arrival.attachments().stream().mapToLong(Attached::size).sum();
      if (Never.said(e)) {
        view.log().info("Never room for the attachments of message " + arrival.id() + ": "
            + e.getMessage());
        throw new NotTaken(Frame.Result.TOO_LARGE, NotTaken.neverRoomForAttachments(bytes,
            arrival.attachments().size()));
      }
      view.log().info("No room now for the attachments of message " + arrival.id() + ": "
          + e.getMessage());
      throw new NotTaken(Frame.Result.BUSY, NotTaken.noRoomForAttachments(bytes));
    }
  }

  private static Incoming incoming(Arrival arrival) {
    List<Hop> history = new ArrayList<>();
    for (Frame.Hop hop : arrival.history()) {
      history.add(new Hop(hop.node(), hop.node(), hop.kind().wire(), "", hop.at(), null,
          Set.of(), arrival.priority(), Map.of(), null, hop.id(), hop.name()));
    }
    return new Incoming(arrival.traceId(), arrival.payload(), Carrying.tagsIn(arrival.tags()),
        Carrying.priorityIn(arrival.priority()), history);
  }

  @Override
  public void offerAgain(String memberId) {
    for (Member member : view.members().processing()) {
      if (member.nodeId().equals(memberId)) {
        // false needs nothing: a nudge is pending, the node is stopping, or nothing waits
        var _ = member.offerAgain();
      }
    }
  }

  @Override
  public List<String> senders() {
    return ofTypes(List.of("bridge-out", "bridge-call"));
  }

  @Override
  public List<String> watchers() {
    return view.members().all().stream().filter(m -> "bridge-status".equals(m.type()))
        .map(Member::nodeId).toList();
  }

  private List<String> ofTypes(List<String> types) {
    return view.members().processing().stream().filter(m -> types.contains(m.type()))
        .map(Member::nodeId).toList();
  }

  @Override
  public boolean emitStatus(String memberId, Status status) throws StatusRefused {
    for (Member member : view.members().all()) {
      if (member.nodeId().equals(memberId)) {
        try {
          member.emit(StatusPayload.message(view, status));
          return true;
        } catch (TriggerDisabled e) {
          // busy (Overloaded), switched off, or redeployed (MemberGone): not taken now
          throw new StatusRefused(member.name(), e.getMessage());
        } catch (NodeError e) {
          view.log().warn("Bridge Status '" + member.name() + "' did not take the state: "
              + e.getMessage());
          return false;
        }
      }
    }
    return false;
  }

  @Override
  public void statusText(String text) {
    view.statusText(text);
  }

  @Override
  public OwnSecrets secrets() {
    try {
      return view.ownSecrets();
    } catch (NodeError e) {
      throw new IllegalStateException(e.getMessage(), e);
    }
  }

  @Override
  public Path data() {
    try {
      Path folder = view.pluginData().resolve("pairings").resolve(view.serviceName());
      java.nio.file.Files.createDirectories(folder);
      return folder;
    } catch (NodeError | java.io.IOException e) {
      throw new IllegalStateException("The pairing's folder cannot be used: " + e.getMessage(), e);
    }
  }

  @Override
  public NodeMemory memory() {
    return view.memory();
  }

  @Override
  public com.modcron.bridge.protocol.session.Dialler dialler() {
    return view.dialler();
  }

  @Override
  public Logger log() {
    return view.log();
  }
}
