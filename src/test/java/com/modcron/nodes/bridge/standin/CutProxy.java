// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.bridge.standin;

import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;

/**
 * A TCP proxy between a connecting side and a listening side, for tests, that cuts the
 * connections it carries in three ways: both ends see the cut; only the connecting end sees it
 * (the listening end's socket stays open and silent); only the listening end sees it. A side that
 * does not see a cut finds out by its liveness check, or when a newer connection replaces it.
 */
public final class CutProxy implements AutoCloseable {
  /** Who sees a cut. */
  public enum Seen {
    /** Both ends are closed. */
    BOTH,
    /** The connecting end is closed; the listening end hears nothing more. */
    CONNECTING_ONLY,
    /** The listening end is closed; the connecting end hears nothing more. */
    LISTENING_ONLY
  }

  private final ServerSocket server;
  private final int targetPort;
  private final List<Pair> pairs = new CopyOnWriteArrayList<>();
  private final Thread acceptor;
  private volatile boolean closed;

  private static final class Pair {
    final Socket connecting;
    final Socket listening;
    volatile boolean silent;

    Pair(Socket connecting, Socket listening) {
      this.connecting = connecting;
      this.listening = listening;
    }
  }

  /**
   * Starts a proxy to a port on this host.
   *
   * @param targetPort the listening side's port
   * @throws IOException if it cannot listen
   */
  public CutProxy(int targetPort) throws IOException {
    this.targetPort = targetPort;
    this.server = new ServerSocket(0, 50, InetAddress.getLoopbackAddress());
    this.acceptor = Thread.ofPlatform().daemon().name("cut-proxy").start(this::accept);
  }

  /** {@return the proxy's port} */
  public int port() {
    return server.getLocalPort();
  }

  private void accept() {
    while (!closed) {
      try {
        Socket in = server.accept();
        Socket out = new Socket();
        try {
          out.connect(new InetSocketAddress(InetAddress.getLoopbackAddress(), targetPort), 5000);
        } catch (IOException e) {
          in.close();
          continue;
        }
        Pair pair = new Pair(in, out);
        pairs.add(pair);
        pump(pair, in.getInputStream(), out.getOutputStream());
        pump(pair, out.getInputStream(), in.getOutputStream());
      } catch (IOException e) {
        if (closed) {
          return;
        }
      }
    }
  }

  private void pump(Pair pair, InputStream from, OutputStream to) {
    Thread.ofVirtual().start(() -> {
      byte[] buffer = new byte[65536];
      try {
        int n;
        while ((n = from.read(buffer)) >= 0) {
          if (pair.silent) {
            continue; // swallowed: the far end hears nothing
          }
          to.write(buffer, 0, n);
          to.flush();
        }
      } catch (IOException e) {
        // cut
      }
      if (!pair.silent) {
        closeQuietly(pair.connecting);
        closeQuietly(pair.listening);
        pairs.remove(pair);
      }
    });
  }

  /**
   * Cuts every connection it carries now.
   *
   * @param seen who sees the cut
   */
  public void cut(Seen seen) {
    List<Pair> now = List.copyOf(pairs);
    pairs.removeAll(now);
    for (Pair pair : now) {
      switch (seen) {
        case BOTH -> {
          closeQuietly(pair.connecting);
          closeQuietly(pair.listening);
        }
        case CONNECTING_ONLY -> {
          pair.silent = true;
          closeQuietly(pair.connecting);
          // the listening socket stays open and hears nothing more; dropped when it closes
        }
        case LISTENING_ONLY -> {
          pair.silent = true;
          closeQuietly(pair.listening);
        }
      }
    }
  }

  /** {@return how many connections it carries now} */
  public int carrying() {
    return pairs.size();
  }

  private static void closeQuietly(Socket socket) {
    try {
      socket.close();
    } catch (IOException e) {
      // closed already
    }
  }

  @Override
  public void close() throws IOException {
    closed = true;
    server.close();
    cut(Seen.BOTH);
    acceptor.interrupt();
  }
}
