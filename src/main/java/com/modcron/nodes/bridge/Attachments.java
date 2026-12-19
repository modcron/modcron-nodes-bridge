// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.bridge;

import com.modcron.node.Attachment;
import com.modcron.node.MemoryLease;
import com.modcron.node.Message;

/** Attachments put on messages from working memory, as they are, never copied beside it. */
final class Attachments {
  private Attachments() {}

  /**
   * {@return the message with these bytes attached from the lease they are counted in}: the array
   * is given up and the message is counted from then on. A host that counts no working memory
   * (none with a server) makes no such attachments: there the message takes the bytes itself.
   *
   * @param message the message
   * @param lease the lease the bytes are counted in
   * @param name the attachment's name
   * @param contentType its media type
   * @param bytes the bytes, given up
   */
  static Message attach(Message message, MemoryLease lease, String name, String contentType,
      byte[] bytes) {
    Attachment made;
    try {
      made = lease.attachment(name, contentType, bytes);
    } catch (UnsupportedOperationException e) {
      return message.withAttachment(name, contentType, bytes);
    }
    return message.withAttachment(made);
  }
}
