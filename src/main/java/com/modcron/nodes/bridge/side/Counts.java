// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.bridge.side;

import java.util.LinkedHashMap;
import java.util.Map;
import java.util.concurrent.atomic.AtomicLong;

/** A pairing's counts since it started, as Monitor shows them beside its state. */
public final class Counts {
  /** Messages the other side took from this side. */
  final AtomicLong sent = new AtomicLong();
  /** Messages this side took from the other side. */
  final AtomicLong taken = new AtomicLong();
  /** Messages that left by an error output. */
  final AtomicLong failed = new AtomicLong();
  /** Messages dropped because the other side was offline. */
  final AtomicLong dropped = new AtomicLong();
  /** Messages that came again and were not handed on again. */
  final AtomicLong repeats = new AtomicLong();

  /**
   * {@return the counts by name, with how many wait now}
   *
   * @param waiting how many wait for their acknowledgement
   */
  Map<String, Long> asMap(long waiting) {
    Map<String, Long> map = new LinkedHashMap<>();
    map.put("sent", sent.get());
    map.put("taken", taken.get());
    map.put("waiting", waiting);
    map.put("failed", failed.get());
    map.put("dropped", dropped.get());
    map.put("repeatsSkipped", repeats.get());
    return map;
  }
}
