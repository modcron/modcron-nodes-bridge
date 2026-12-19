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
public final class BytesAttachment implements Attachment {
  private final String name;
  private final String contentType;
  private final byte[] bytes;

  BytesAttachment(String name, String contentType, byte[] bytes) {
    this(name, contentType, bytes, true);
  }

  private BytesAttachment(String name, String contentType, byte[] bytes, boolean copy) {
    this.name = name;
    this.contentType = contentType;
    this.bytes = copy ? bytes.clone() : bytes;
  }

  /**
   * {@return an attachment of an array given up, not copied}: as the engine's working memory
   * makes one ({@code MemoryLease.attachment})
   *
   * @param name its name
   * @param contentType its media type
   * @param bytes the array, never changed after
   */
  public static BytesAttachment givenUp(String name, String contentType, byte[] bytes) {
    return new BytesAttachment(name, contentType, bytes, false);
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
