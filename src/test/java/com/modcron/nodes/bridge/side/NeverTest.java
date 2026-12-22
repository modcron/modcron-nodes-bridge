// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.bridge.side;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

import com.modcron.node.Overloaded;
import com.modcron.nodes.bridge.standin.OlderServer;
import com.modcron.nodes.bridge.standin.SayingNever;
import org.junit.jupiter.api.Test;

/** "Never" is the server's {@code never()} where it has one, else its words. */
class NeverTest {
  private static final String NEVER_WORDS = "Bridge In asked for 800 MB of working memory: more"
      + " than this server can ever give one node (heap 512 MB). Lower the node's limit.";
  private static final String NOT_NOW_WORDS = "Bridge In asked for 80 MB of working memory; others"
      + " hold 400 MB of 420 MB. Try again when they finish.";

  @Test
  void anOlderServerSaysItInItsWords() {
    assumeTrue(OlderServer.refusalSaysNeverOnlyInWords(), "an older server's refusal");
    assertThat(Never.said(new Overloaded(NEVER_WORDS))).isTrue();
    assertThat(Never.said(new Overloaded(NEVER_WORDS, NEVER_WORDS, "Lower it."))).isTrue();
    assertThat(Never.said(new Overloaded(NOT_NOW_WORDS))).isFalse();
    assertThat(Never.said(new Overloaded("the inbox of x is closed for want of memory; try again"
        + " later"))).isFalse();
  }

  @Test
  void aServerWithNeverIsTakenAtItsWordNotItsPhrase() {
    assertThat(Never.said(new SayingNever(NOT_NOW_WORDS, true))).isTrue();
    assertThat(Never.said(new SayingNever(NEVER_WORDS, false))).isFalse();
  }
}
