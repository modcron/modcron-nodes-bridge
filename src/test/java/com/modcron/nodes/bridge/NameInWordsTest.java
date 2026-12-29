// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.bridge;

import static org.assertj.core.api.Assertions.assertThat;

import com.modcron.nodes.bridge.side.NameInWords;
import org.junit.jupiter.api.Test;

/** A name as a log line or words sent back show it. */
class NameInWordsTest {
  @Test
  void aNameIsQuotedAndItsControlCharactersAreWrittenOut() {
    assertThat(NameInWords.of("a/b.png")).isEqualTo("'a/b.png'");
    assertThat(NameInWords.of("a\nb\rc\td\u0007e\u0085f\u2028g\u2029"))
        .isEqualTo("'a\\nb\\rc\\td\\u0007e\\u0085f\\u2028g\\u2029'");
  }

  @Test
  void aLongNameHasItsMiddleLeftOut() {
    assertThat(NameInWords.of("x".repeat(80))).isEqualTo("'" + "x".repeat(80) + "'");
    assertThat(NameInWords.of("a".repeat(100) + "z".repeat(100) + ".png"))
        .isEqualTo("'" + "a".repeat(40) + "…" + "z".repeat(35) + ".png'");
    assertThat(NameInWords.of("😀".repeat(100)))
        .isEqualTo("'" + "😀".repeat(40) + "…" + "😀".repeat(39) + "'");
  }

  @Test
  void aShortNameWithCharactersOfTwoUnitsIsShownAsItIs() {
    assertThat(NameInWords.of("a😀b.png")).isEqualTo("'a😀b.png'");
    assertThat(NameInWords.of("😀".repeat(60))).isEqualTo("'" + "😀".repeat(60) + "'");
  }

  @Test
  void aWrittenOutCharacterIsNeverCutInTwo() {
    assertThat(NameInWords.of("\u0007".repeat(100)))
        .isEqualTo("'" + "\\u0007".repeat(6) + "…" + "\\u0007".repeat(6) + "'");
  }
}
