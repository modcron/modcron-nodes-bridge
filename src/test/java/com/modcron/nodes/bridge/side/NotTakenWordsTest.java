// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.bridge.side;

import static org.assertj.core.api.Assertions.assertThat;

import org.junit.jupiter.api.Test;

/** The words sent back to the other side that name an attachment. */
class NotTakenWordsTest {
  @Test
  void theNameOfAnAttachmentThatDoesNotMatchIsSentBackOnOneLine() {
    assertThat(NotTaken.notItsSha256("in\nvoice.png"))
        .isEqualTo("the attachment 'in\\nvoice.png' does not match its sha256");
  }
}
