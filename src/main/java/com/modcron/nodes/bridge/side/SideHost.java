// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.bridge.side;

import com.modcron.node.Logger;
import com.modcron.node.NodeMemory;
import com.modcron.node.OwnSecrets;
import java.nio.file.Path;
import java.time.Duration;
import java.util.List;

/**
 * What the engine gives a running pairing: the service's link or endpoint host of Node API 0.10
 * ({@code LinkHost}, {@code EndpointHost}), with its members, seen as a pairing needs them. The
 * pairing's own logic depends on this alone, so it runs unchanged on the engine and in tests.
 */
public interface SideHost {
  /** {@return this server's id, made once and kept with its data} */
  String serverId();

  /** {@return this server's name} */
  String serverName();

  /** {@return the pairing service's name} */
  String pairingName();

  /** {@return the Bridge In nodes of this pairing, disabled ones included} */
  List<Taker> takers();

  /**
   * {@return a number that moves whenever this pairing's nodes change (a node added, removed or
   *     deployed again); the engine's {@code Members.generation()}. A side reads it each second and
   *     sends its offers again when it moved.}
   */
  long membersGeneration();

  /**
   * Hands a message to a Bridge In: into its flow, held for an answer when it is a call. Returns
   * once the message is in the flow.
   *
   * @param taker the Bridge In
   * @param arrival the message
   * @param deadline for a call, how long its caller waits; null for a send
   * @param answering for a call, where its answer goes; null for a send
   * @throws NotTaken busy (try again) or refused, in words
   */
  void hand(Taker taker, Arrival arrival, Duration deadline, Answering answering) throws NotTaken;

  /**
   * Offers a Bridge Out or Bridge Call node its handed-back messages again: an outcome is known.
   *
   * @param memberId the node
   */
  void offerAgain(String memberId);

  /** {@return the Bridge Out and Bridge Call nodes of this pairing} */
  List<String> senders();

  /** {@return the Bridge Status nodes of this pairing} */
  List<String> watchers();

  /**
   * Sends a state from a Bridge Status node.
   *
   * @param memberId the node
   * @param status the state
   * @return true if the node took it; false if it failed for good (the host has said why) or the
   *     node is not one of the members
   * @throws StatusRefused the node did not take it now: the side offers it again
   */
  boolean emitStatus(String memberId, Status status) throws StatusRefused;

  /**
   * The pairing's status line in the Services view and Monitor.
   *
   * @param text one line, at most 120 characters
   */
  void statusText(String text);

  /** {@return the pairing's own secrets: its key pair, the other side's key, an open code} */
  OwnSecrets secrets();

  /** {@return a folder of this pairing's own: the ids it took and when it first sent} */
  Path data();

  /**
   * {@return working memory for the attachments of a message being received, until it is in a
   *     flow: the namespace's share, or the server's for a server service}
   */
  NodeMemory memory();

  /**
   * {@return how a connecting side opens its connections: the JDK's own client unless the engine
   *     gives one that counts and closes them}
   */
  default com.modcron.bridge.protocol.session.Dialler dialler() {
    return com.modcron.bridge.protocol.session.Dialler.jdk();
  }

  /**
   * {@return the pairing code in the service's settings now, read afresh (the engine keeps it as a
   *     secret and does not start the pairing again when only a secret changes); null or blank when
   *     there is none or the host cannot tell. A connecting side pairs again with a code that
   *     differs from the one it started with.}
   */
  default String pastedCodeNow() {
    return null;
  }

  /** {@return the pairing's log} */
  Logger log();
}
