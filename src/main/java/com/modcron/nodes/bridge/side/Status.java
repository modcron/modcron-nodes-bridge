// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.bridge.side;

import java.time.Instant;

/**
 * A pairing's state, as Bridge Status sends it.
 *
 * @param pairing the pairing's name
 * @param state up, down or starting
 * @param otherSide who the other side is, as far as known; null before it was ever reached
 * @param since since when
 * @param reason why it is down, in words; null when up
 */
public record Status(String pairing, State state, OtherSide otherSide, Instant since,
    String reason) {
  /** Up, down or starting. */
  public enum State {
    /** Connected, both hellos passed. */
    UP,
    /** Not connected. */
    DOWN,
    /** Not connected yet since the pairing started. */
    STARTING;

    /** {@return the word in payloads and Monitor} */
    public String word() {
      return name().toLowerCase(java.util.Locale.ROOT);
    }
  }

  /**
   * The other side, as its {@code hello} said.
   *
   * @param kind server or app
   * @param name its name
   * @param id its stable id
   */
  public record OtherSide(String kind, String name, String id) {}
}
