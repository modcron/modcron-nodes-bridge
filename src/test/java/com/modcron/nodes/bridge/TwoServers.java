// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.bridge;

import com.modcron.node.ServiceRole;
import com.modcron.nodes.bridge.standin.CutProxy;
import com.modcron.nodes.bridge.standin.StandInServer;
import java.nio.file.Path;
import java.time.Duration;
import java.util.function.BooleanSupplier;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

/** Two stand-in servers paired: "alpha" listens, "beta" connects with alpha's code. */
final class TwoServers implements AutoCloseable {
  static final JsonMapper JSON = JsonMapper.builder().build();

  final StandInServer alpha;
  final StandInServer beta;

  /**
   * Makes the two servers; call {@link #pairAndStart} after adding nodes.
   *
   * @param dir a folder for their data
   */
  TwoServers(Path dir) throws Exception {
    alpha = new StandInServer("alpha", dir.resolve("alpha"));
    beta = new StandInServer("beta", dir.resolve("beta"));
  }

  static BridgePairing listening(String path, String address) {
    return new BridgePairing(ServiceRole.LISTEN, null, "/" + path, address, null, null, 64, 4);
  }

  static BridgePairing connecting(String code) {
    return new BridgePairing(ServiceRole.CONNECT, null, null, null, code, null, 64, 4);
  }

  CutProxy proxy;

  /** The code beta was started with. */
  String code;

  /** Starts alpha listening, makes its code, starts beta connecting with it, waits until up. */
  void pairAndStart() throws Exception {
    pairAndStart(false);
  }

  /**
   * As {@link #pairAndStart()}, beta reaching alpha through a proxy that can cut the connection.
   *
   * @param viaProxy whether through a {@link CutProxy}
   */
  void pairAndStart(boolean viaProxy) throws Exception {
    alpha.pairing("to-beta", listening("beta", null));
    alpha.start();
    String address = alpha.address("beta");
    if (viaProxy) {
      proxy = new CutProxy(alpha.port());
      address = "ws://127.0.0.1:" + proxy.port() + "/bridge/beta";
    }
    alpha.redeployPairing("to-beta", listening("beta", address));
    code = alpha.side("to-beta").makeCode().text();
    beta.pairing("to-alpha", connecting(code));
    beta.start();
    try {
      await(() -> up(alpha, "to-beta") && up(beta, "to-alpha"), Duration.ofSeconds(20),
          "both sides up");
    } catch (AssertionError e) {
      throw new AssertionError(e.getMessage() + "; alpha: " + alpha.statusText("to-beta")
          + "; beta: " + beta.statusText("to-alpha") + "; logs: " + alpha.logLines() + " "
          + beta.logLines(), e);
    }
  }

  static boolean up(StandInServer server, String pairing) {
    try {
      return server.side(pairing).isUp();
    } catch (Exception e) {
      return false;
    }
  }

  static com.modcron.nodes.bridge.side.Side side(StandInServer server, String pairing) {
    try {
      return server.side(pairing);
    } catch (com.modcron.node.NodeError e) {
      throw new AssertionError(e.getMessage(), e);
    }
  }

  static JsonNode json(String text) {
    return JSON.readTree(text);
  }

  static void await(BooleanSupplier condition, Duration within, String what) {
    long end = System.nanoTime() + within.toNanos();
    while (!condition.getAsBoolean()) {
      if (System.nanoTime() > end) {
        throw new AssertionError("not within " + within + ": " + what);
      }
      try {
        Thread.sleep(20);
      } catch (InterruptedException e) {
        Thread.currentThread().interrupt();
        throw new AssertionError("interrupted");
      }
    }
  }

  @Override
  public void close() throws java.io.IOException {
    beta.close();
    alpha.close();
    if (proxy != null) {
      proxy.close();
    }
  }
}
