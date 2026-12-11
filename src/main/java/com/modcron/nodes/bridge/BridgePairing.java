// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.bridge;

import com.modcron.node.Field;
import com.modcron.node.FieldKind;
import com.modcron.node.Problem;
import com.modcron.node.ServiceRole;
import com.modcron.node.ServiceType;
import com.modcron.nodes.bridge.side.Side;
import java.net.URI;
import java.util.ArrayList;
import java.util.List;
import java.util.regex.Pattern;

/**
 * The Bridge pairing service: one pairing with another server or an app, listening or connecting.
 * Its key pair, the other side's pinned key and an open pairing code are the service's own secrets;
 * nothing else about the other side is typed in.
 *
 * <p>A listening pairing runs its endpoint ({@link PairingEndpoint}) at {@code /bridge<path>} on the
 * flows listener; a connecting one runs its link ({@link PairingLink}).
 *
 * @param role listen or connect
 * @param listener listening: the flows listener
 * @param path listening: the path under {@code /bridge} on the flows listener, such as {@code
 *     /branch-office}
 * @param address connecting: the other side's address; listening: this server's own, as the other
 *     side reaches it
 * @param pairingCode a pairing code the other side made, pasted once
 * @param otherSideUi the other server's UI address, for a link from the nodes
 * @param maxMessageMiB the largest message this side takes
 * @param windowMiB the most unacknowledged bytes towards this side
 */
@ServiceType(
    id = "bridge-pairing",
    name = "Bridge pairing",
    icon = "arrows-exchange",
    endpoint = PairingEndpoint.class,
    link = PairingLink.class,
    roleField = "role",
    prefix = "bridge",
    description =
        "One paired, encrypted, reliable connection to another Modcron server or to an app."
            + " One side listens (on the flows port, at /bridge/<path>) and makes a pairing code;"
            + " the other connects, with the code pasted here once. Bridge In, Bridge Out, Bridge"
            + " Call and Bridge Status nodes pick it by name. Make a code: right-click a Bridge"
            + " node of this pairing in Operate › Make pairing code; it is shown in the node log"
            + " and valid 10 minutes.")
public record BridgePairing(
    @Field(
            label = "Role",
            defaultValue = "\"CONNECT\"",
            required = true,
            help =
                "Listen: the other side connects to this server, on the flows port. Connect: this"
                    + " server connects to the other side (it may sit behind NAT or a VPN). An app"
                    + " always listens, so a pairing with an app connects.")
        ServiceRole role,
    @Field(
            label = "Listener",
            kind = FieldKind.LISTENER,
            pathField = "path",
            webSocket = true,
            showWhen = "role=LISTEN",
            help = "Listening: the flows listener; empty for the standard one.")
        String listener,
    @Field(
            label = "Path",
            showWhen = "role=LISTEN",
            help =
                "Listening: the path under /bridge on the flows port, such as /branch-office:"
                    + " a '/', then letters, digits, '-' and '_'.")
        String path,
    @Field(
            label = "Address",
            help =
                "Connecting: the other side's address, such as wss://example.com/modcron-bridge"
                    + " (not needed when the pasted code has one). Listening: this server's own"
                    + " address as the other side reaches it, such as"
                    + " wss://modcron.example.com/bridge/branch-office; it goes into the codes"
                    + " this side makes.")
        String address,
    @Field(
            label = "Pairing code",
            kind = FieldKind.SECRET,
            help =
                "The code the other side made, pasted once (it starts with mcb1:). Pasting a new"
                    + " one ends the earlier pairing. Leave it empty on the side that makes the"
                    + " code.")
        String pairingCode,
    @Field(
            label = "Other side's UI",
            help = "Optional: the other server's UI address; the nodes link to it.")
        String otherSideUi,
    @Field(
            label = "Largest message (MiB)",
            kind = FieldKind.NUMBER,
            defaultValue = "64",
            help = "The largest message this side takes, attachments included.")
        Integer maxMessageMiB,
    @Field(
            label = "Window (MiB)",
            kind = FieldKind.NUMBER,
            defaultValue = "4",
            help =
                "The most message bytes the other side may have unacknowledged towards this"
                    + " side at once, so a fast side cannot swamp a slow one.")
        Integer windowMiB) {

  static final Pattern PATH = Pattern.compile("/[A-Za-z0-9_-]{1,64}");

  /** {@return listen or connect; unset is listen, as the engine runs it} */
  public Side.Role roleOrDefault() {
    return role == ServiceRole.CONNECT ? Side.Role.CONNECT : Side.Role.LISTEN;
  }

  /** {@return the largest message this side takes, in bytes} */
  public long maxMessageBytes() {
    return (maxMessageMiB == null || maxMessageMiB < 1 ? 64L : maxMessageMiB) << 20;
  }

  /** {@return the window towards this side, in bytes} */
  public long windowBytes() {
    return (windowMiB == null || windowMiB < 1 ? 4L : windowMiB) << 20;
  }

  /** {@return the address, or null} */
  public URI addressOrNull() {
    return address == null || address.isBlank() ? null : URI.create(address.strip());
  }

  /** {@return how the side runs} */
  public Side.Settings sideSettings() {
    return Side.Settings.of(roleOrDefault(), addressOrNull(), pairingCode, maxMessageBytes(),
        windowBytes());
  }

  /** {@return what is wrong with these settings, for the draft check} */
  public List<Problem> problems() {
    List<Problem> problems = new ArrayList<>();
    if (roleOrDefault() == Side.Role.LISTEN
        && (path == null || !PATH.matcher(path.strip()).matches())) {
      problems.add(Problem.error("path", "Listening needs a path under /bridge, such as"
          + " /branch-office: a '/', then 1 to 64 letters, digits, '-' or '_'."));
    }
    if (roleOrDefault() == Side.Role.LISTEN) {
      // TODO(landing blocker): drop once a control action can answer its caller alone (ActionAnswer)
      problems.add(Problem.warning("role", "For now, Make pairing code writes the code to the node"
          + " log, where anyone who may read this server's log sees it: pair right after making"
          + " it. A code works once and for 10 minutes."));
    }
    if (address != null && !address.isBlank()) {
      try {
        URI uri = URI.create(address.strip());
        if (!"ws".equals(uri.getScheme()) && !"wss".equals(uri.getScheme())) {
          problems.add(Problem.error("address", "The address starts with ws:// or wss://."));
        }
      } catch (IllegalArgumentException e) {
        problems.add(Problem.error("address", "The address cannot be read: " + e.getMessage()));
      }
    } else if (roleOrDefault() == Side.Role.CONNECT
        && (pairingCode == null || pairingCode.isBlank())) {
      problems.add(Problem.error("address", "Connecting needs the other side's address, or a"
          + " pasted pairing code that has one."));
    }
    return problems;
  }
}
