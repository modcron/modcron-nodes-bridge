// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.bridge;

import com.modcron.node.LinkHost;
import com.modcron.node.MemberGone;
import com.modcron.node.ServiceLink;
import com.modcron.node.ServiceState;
import com.modcron.nodes.bridge.side.Side;
import java.time.Clock;

/** The connecting side of a Bridge pairing: one connection to the other side, kept up. */
public final class PairingLink implements ServiceLink<BridgePairing>, PairingInstance {
  private volatile Side side;

  @Override
  public void start(LinkHost<BridgePairing> host) throws Exception {
    Side started = new Side(new EngineSideHost(EngineSideHost.of(host)),
        host.settings().sideSettings(), Clock.systemUTC());
    side = started;
    started.start();
  }

  @Override
  public ServiceState state() {
    return EngineSideHost.state(side);
  }


  @Override
  public Side side() {
    Side running = side;
    if (running == null) {
      throw new MemberGone("The pairing is not running yet");
    }
    return running;
  }

  @Override
  public void stop() {
    Side running = side;
    side = null;
    if (running != null) {
      running.close();
    }
  }
}
