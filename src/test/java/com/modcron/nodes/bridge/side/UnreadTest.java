// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.bridge.side;

import static org.assertj.core.api.Assertions.assertThat;

import com.modcron.bridge.protocol.FrameCodec;
import java.nio.charset.StandardCharsets;
import java.util.UUID;
import org.junit.jupiter.api.Test;

/**
 * A message refused before it was read is held at its name, read by a scan that builds nothing:
 * where a key comes twice, the scan takes what the frame reader takes, as the library's peek.
 */
class UnreadTest {
  private static final UUID A = UUID.fromString("00000000-0000-0000-0000-00000000000a");
  private static final UUID B = UUID.fromString("00000000-0000-0000-0000-00000000000b");

  private static byte[] bytes(String json) {
    return json.getBytes(StandardCharsets.UTF_8);
  }

  @Test
  void aMessagesKindIdNameAndCallPastWhatItCarries() {
    Intake.Unread m = Intake.unread(bytes("{\"t\":\"msg\",\"payload\":{\"rows\":[{\"to\":\"x\"},[1,"
        + "{\"id\":\"" + B + "\"}]]},\"id\":\"" + A + "\",\"to\":\"orders\",\"call\":true,"
        + "\"timeoutMs\":4000}"));
    assertThat(m).isEqualTo(new Intake.Unread("msg", A, "orders", true, 4000L));
  }

  @Test
  void whereAKeyComesTwiceTheFirstKindAndTheLastIdAsTheLibrarysPeek() {
    byte[] json = bytes("{\"t\":\"msg\",\"id\":\"" + B + "\",\"t\":\"ack\",\"to\":\"a\","
        + "\"to\":\"b\",\"id\":\"" + A + "\"}");
    Intake.Unread m = Intake.unread(json);
    FrameCodec.Peek peek = FrameCodec.peek(json);
    assertThat(m.type()).isEqualTo(peek.type()).isEqualTo("msg");
    assertThat(m.id()).isEqualTo(peek.id()).isEqualTo(A);
    assertThat(m.to()).isEqualTo("b");
  }

  @Test
  void notAnObjectIsNothing() {
    assertThat(Intake.unread(bytes("[1,2]"))).isNull();
    assertThat(Intake.unread(bytes("{\"t\":"))).isNull();
  }
}
