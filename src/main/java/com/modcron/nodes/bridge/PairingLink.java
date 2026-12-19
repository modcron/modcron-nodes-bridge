// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.bridge;

import com.modcron.node.LinkHost;
import com.modcron.node.MemberGone;
import com.modcron.node.NodeError;
import com.modcron.node.ServiceLink;
import com.modcron.node.ServiceState;
import com.modcron.nodes.bridge.side.Side;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.function.Supplier;

/**
 * The connecting side of a Bridge pairing: one connection to the other side, kept up.
 *
 * <p>A pairing with neither an address nor a pairing code yet is not broken: it is unpaired, and
 * says so. It reads its settings again on a short, bounded back-off, and connects on its own once a code
 * or an address is there, with no reset and no new deploy. Once running, its side reads the code in
 * the settings each second, and pairs again when a new one is pasted (the engine keeps the code
 * as a secret and does not start the link again for it).
 */
public final class PairingLink implements ServiceLink<BridgePairing>, PairingInstance {
  /** The words of a pairing that has no code or address yet (unpaired). */
  static final String NOT_PAIRED = "Not paired yet: paste a pairing code on this service, or make"
      + " one here";

  /** The state word of a pairing that has no code or address yet (unpaired). */
  static final String UNPAIRED_WORD = "unpaired";

  private static final Duration FIRST_WAIT = Duration.ofSeconds(1);
  private static final Duration LONGEST_WAIT = Duration.ofSeconds(5);

  private final Clock clock = Clock.systemUTC();
  private final Duration firstWait;
  private final Duration longestWait;
  private volatile Side side;
  private volatile Instant unpairedSince;
  private volatile boolean stopped;
  private ScheduledExecutorService waiter;
  private EngineSideHost.View view;
  private Supplier<BridgePairing> settings;
  private String lastProblem;

  /** Makes a link; the engine does. */
  public PairingLink() {
    this(FIRST_WAIT, LONGEST_WAIT);
  }

  PairingLink(Duration firstWait, Duration longestWait) {
    this.firstWait = firstWait;
    this.longestWait = longestWait;
  }

  @Override
  public void start(LinkHost<BridgePairing> host) throws Exception {
    begin(EngineSideHost.of(host), host::settings);
  }

  /**
   * Starts the pairing, or stays unpaired until it has a code.
   *
   * @param on what the engine gives the link
   * @param current the service's settings as they are now, read afresh each time
   */
  void begin(EngineSideHost.View on, Supplier<BridgePairing> current) throws Exception {
    BridgePairing now = current.get();
    if (!now.awaitsCode()) {
      run(on, now, current);
      return;
    }
    synchronized (this) {
      if (stopped) {
        return;
      }
      view = on;
      settings = current;
      unpairedSince = clock.instant();
      on.statusText(NOT_PAIRED);
      waiter = Executors.newSingleThreadScheduledExecutor(
          Thread.ofPlatform().daemon().name("bridge-wait-" + on.serviceName()).factory());
      later(firstWait);
    }
  }

  private void run(EngineSideHost.View on, BridgePairing now, Supplier<BridgePairing> current)
      throws NodeError {
    // the side reads the settings again each second: a new code pasted later pairs again
    Side started = new Side(new EngineSideHost(on, current),
        now.sideSettings(on.memory().share()), clock);
    synchronized (this) {
      if (stopped) {
        started.close();
        return;
      }
      side = started;
    }
    try {
      started.start();
    } catch (RuntimeException e) {
      synchronized (this) {
        if (side == started) {
          side = null;
        }
      }
      started.close();
      throw e;
    }
  }

  private synchronized void later(Duration after) {
    if (stopped || waiter == null) {
      return;
    }
    try {
      var _ = waiter.schedule(() -> look(after), after.toMillis(), TimeUnit.MILLISECONDS);
    } catch (java.util.concurrent.RejectedExecutionException e) {
      // stopped meanwhile
    }
  }

  private void look(Duration last) {
    Duration next = last.multipliedBy(2).compareTo(longestWait) > 0 ? longestWait
        : last.multipliedBy(2);
    try {
      BridgePairing now = settings.get();
      if (now.awaitsCode()) {
        later(next);
        return;
      }
      run(view, now, settings);
      synchronized (this) {
        unpairedSince = null;
        if (waiter != null) {
          waiter.shutdown();
        }
      }
    } catch (NodeError | RuntimeException e) {
      String words = e.getMessage() == null ? e.toString() : e.getMessage();
      if (!words.equals(lastProblem)) {
        lastProblem = words;
        view.log().warn("The pairing cannot start yet: " + words);
        view.statusText("Cannot pair yet: " + words);
      }
      later(next);
    }
  }

  @Override
  public ServiceState state() {
    Instant since = unpairedSince;
    if (side == null && since != null) {
      return ServiceState.of(UNPAIRED_WORD, since);
    }
    return EngineSideHost.state(side);
  }

  @Override
  public Side side() {
    Side running = side;
    if (running == null) {
      throw new MemberGone(unpairedSince != null ? NOT_PAIRED : "The pairing is not running yet");
    }
    return running;
  }

  @Override
  public void stop() {
    Side running;
    synchronized (this) {
      stopped = true;
      running = side;
      side = null;
      unpairedSince = null;
      if (waiter != null) {
        waiter.shutdownNow();
      }
    }
    if (running != null) {
      running.close();
    }
  }
}
