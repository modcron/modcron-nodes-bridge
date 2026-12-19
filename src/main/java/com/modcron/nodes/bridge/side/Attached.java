// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.bridge.side;

import com.modcron.bridge.protocol.Frame.AttachmentInfo;
import java.nio.ByteBuffer;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.HexFormat;

/**
 * An attachment as it crosses a bridge: its name, media type and bytes. The bytes are read-only and
 * not copied. One that arrived keeps the array it was received into, so it can be handed to the
 * flow as it is ({@link #received}).
 */
public final class Attached {
  private final String name;
  private final String contentType;
  private final ByteBuffer data;
  private final byte[] whole;

  /**
   * Makes one.
   *
   * @param name its file name
   * @param contentType its media type
   * @param data its bytes; not copied, never changed
   */
  public Attached(String name, String contentType, ByteBuffer data) {
    this(name, contentType, data, null);
  }

  private Attached(String name, String contentType, ByteBuffer data, byte[] whole) {
    this.name = name;
    this.contentType = contentType;
    this.data = data.asReadOnlyBuffer();
    this.whole = whole;
  }

  /**
   * {@return an attachment that arrived, received whole into this array}
   *
   * @param name its file name
   * @param contentType its media type
   * @param bytes the array it was received into: given up, never changed after
   */
  static Attached received(String name, String contentType, byte[] bytes) {
    return new Attached(name, contentType, ByteBuffer.wrap(bytes), bytes);
  }

  /**
   * {@return the array it was received into, for handing it on without a copy; null when it was
   * made from another node's bytes} The array must not be changed.
   */
  public byte[] receivedArray() {
    return whole;
  }

  /** {@return its file name} */
  public String name() {
    return name;
  }

  /** {@return its media type} */
  public String contentType() {
    return contentType;
  }

  /** {@return its bytes, read-only, from the start} */
  public ByteBuffer data() {
    return data.duplicate();
  }

  /** {@return its length in bytes} */
  public long size() {
    return data.remaining();
  }

  /** {@return its description on the wire, with its SHA-256} */
  public AttachmentInfo info() {
    return new AttachmentInfo(name, contentType, size(), sha256(data()));
  }

  /**
   * {@return the SHA-256 of some bytes, lower-case hexadecimal}
   *
   * @param bytes the bytes
   */
  static String sha256(ByteBuffer bytes) {
    try {
      MessageDigest digest = MessageDigest.getInstance("SHA-256");
      digest.update(bytes);
      return HexFormat.of().formatHex(digest.digest());
    } catch (NoSuchAlgorithmException e) {
      throw new IllegalStateException(e);
    }
  }
}
