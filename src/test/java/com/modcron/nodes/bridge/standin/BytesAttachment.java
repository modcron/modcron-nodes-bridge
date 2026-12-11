// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.bridge.standin;

import com.modcron.node.Attachment;
import java.io.ByteArrayInputStream;
import java.io.InputStream;
import java.nio.ByteBuffer;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.HexFormat;

/** An attachment held in memory, as the stand-in engine keeps it. */
final class BytesAttachment implements Attachment {
  private final String name;
  private final String contentType;
  private final byte[] bytes;

  BytesAttachment(String name, String contentType, byte[] bytes) {
    this.name = name;
    this.contentType = contentType;
    this.bytes = bytes.clone();
  }

  @Override
  public String name() {
    return name;
  }

  @Override
  public String contentType() {
    return contentType;
  }

  @Override
  public long size() {
    return bytes.length;
  }

  @Override
  public String checksum() {
    try {
      return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(bytes));
    } catch (NoSuchAlgorithmException e) {
      throw new IllegalStateException(e);
    }
  }

  @Override
  public InputStream openStream() {
    return new ByteArrayInputStream(bytes);
  }

  @Override
  public ByteBuffer asReadOnlyBuffer() {
    return ByteBuffer.wrap(bytes).asReadOnlyBuffer();
  }

  @Override
  public byte[] copyBytes() {
    return bytes.clone();
  }

  @Override
  public byte[] bytesDoNotModify() {
    return bytes;
  }
}
