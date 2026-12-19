// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.bridge.standin;

import com.modcron.node.Attachment;
import com.modcron.node.MemoryLease;
import com.modcron.node.NodeMemory;
import com.modcron.node.Overloaded;
import java.time.Duration;
import java.util.concurrent.atomic.AtomicLong;

/** Working memory with a bound, as a small server has: a reservation past it is refused. */
public final class BoundedMemory implements NodeMemory {
  private final long most;
  private final AtomicLong held = new AtomicLong();
  private final AtomicLong refused = new AtomicLong();

  /**
   * Makes one.
   *
   * @param most the most bytes held at once
   */
  public BoundedMemory(long most) {
    this.most = most;
  }

  /** {@return the bytes held now} */
  public long held() {
    return held.get();
  }

  /**
   * A message made from a lease's array left the flow: its bytes are no longer counted.
   *
   * @param bytes its attachments' bytes
   */
  public void leftTheFlow(long bytes) {
    held.addAndGet(-bytes);
  }

  /** {@return how many reservations were refused} */
  public long refused() {
    return refused.get();
  }

  @Override
  public MemoryLease reserve(long bytes) throws Overloaded {
    long now = held.addAndGet(bytes);
    if (now > most) {
      held.addAndGet(-bytes);
      refused.incrementAndGet();
      throw new Overloaded("asked for " + bytes + " bytes, " + (now - bytes) + " of " + most
          + " held");
    }
    return new MemoryLease() {
      private long mine = bytes;

      @Override
      public long bytes() {
        return mine;
      }

      @Override
      public void grow(long more) throws Overloaded {
        reserve(more);
        mine += more;
      }

      @Override
      public Attachment attachment(String name, String contentType, byte[] data) {
        // the lease shrinks; the bytes stay counted, now in the message, until it leaves the flow
        mine -= data.length;
        return BytesAttachment.givenUp(name, contentType, data);
      }

      @Override
      public synchronized void close() {
        held.addAndGet(-mine);
        mine = 0;
      }
    };
  }

  @Override
  public MemoryLease reserve(long bytes, Duration wait) throws Overloaded {
    return reserve(bytes);
  }
}
