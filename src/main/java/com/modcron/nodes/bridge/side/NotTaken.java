// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.bridge.side;

import com.modcron.bridge.protocol.Frame.Result;

/** A Bridge In did not take a message: why, as the acknowledgement says it. */
public final class NotTaken extends Exception {
  private static final long serialVersionUID = 1L;

  /** The acknowledgement's result. */
  private final Result result;

  /**
   * Makes one.
   *
   * @param result busy (try again) or refused
   * @param words why
   */
  public NotTaken(Result result, String words) {
    super(words, null, false, false);
    this.result = result;
  }

  /** {@return the acknowledgement's result} */
  public Result result() {
    return result;
  }

  /**
   * {@return what the other side is told when the server can never give the memory a message's
   * attachments need}
   *
   * @param bytes the attachments' size
   * @param count how many attachments there are
   */
  public static String neverRoomForAttachments(long bytes, int count) {
    return Never.TOO_LARGE + (count == 1 ? "Its attachment" : "Its attachments")
        + " would need about " + Sizes.mb(bytes) + " of working memory, more than this server"
        + " can ever give. Send smaller attachments, or split them over several messages";
  }

  /**
   * {@return what the other side is told when there is no room now for a message's attachments}
   *
   * @param bytes the attachments' size
   */
  public static String noRoomForAttachments(long bytes) {
    return "No room now for its attachments (" + Sizes.mb(bytes) + "): it is kept and sent again"
        + " later";
  }

  /**
   * {@return what the other side is told when an attachment's bytes are not the ones its message
   * said would come}
   *
   * @param name the attachment's name, as the other side sent it
   */
  static String notItsSha256(String name) {
    return "the attachment " + NameInWords.of(name) + " does not match its sha256";
  }
}
