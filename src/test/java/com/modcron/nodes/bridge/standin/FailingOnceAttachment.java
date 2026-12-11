// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.bridge.standin;

import com.modcron.node.Attachment;
import java.io.InputStream;
import java.nio.ByteBuffer;
import java.util.concurrent.atomic.AtomicBoolean;

/** An attachment whose bytes cannot be read the first time they are asked for, for tests. */
public final class FailingOnceAttachment implements Attachment {
  private final BytesAttachment bytes;
  private final AtomicBoolean failed = new AtomicBoolean();

  /**
   * An attachment of these bytes.
   *
   * @param name its name
   * @param data its bytes
   */
  public FailingOnceAttachment(String name, byte[] data) {
    this.bytes = new BytesAttachment(name, "application/octet-stream", data);
  }

  /** {@return whether a read failed already} */
  public boolean failed() {
    return failed.get();
  }

  @Override
  public String name() {
    return bytes.name();
  }

  @Override
  public String contentType() {
    return bytes.contentType();
  }

  @Override
  public long size() {
    return bytes.size();
  }

  @Override
  public String checksum() {
    return bytes.checksum();
  }

  @Override
  public InputStream openStream() {
    return bytes.openStream();
  }

  @Override
  public ByteBuffer asReadOnlyBuffer() {
    if (failed.compareAndSet(false, true)) {
      throw new IllegalStateException("the attachment's store is not readable now");
    }
    return bytes.asReadOnlyBuffer();
  }

  @Override
  public byte[] copyBytes() {
    return bytes.copyBytes();
  }

  @Override
  public byte[] bytesDoNotModify() {
    return bytes.bytesDoNotModify();
  }
}
