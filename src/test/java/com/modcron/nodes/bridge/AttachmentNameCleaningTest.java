// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.bridge;

import static org.assertj.core.api.Assertions.assertThat;

import java.nio.charset.StandardCharsets;
import java.util.Collections;
import java.util.List;
import java.util.Set;
import org.junit.jupiter.api.Test;

/** The names given to attachments whose own name no message should carry. */
class AttachmentNameCleaningTest {
  private static List<String> names(String... arrived) {
    return Attachments.names(List.of(arrived), Set.of()).each();
  }

  private static int bytes(String name) {
    return name.getBytes(StandardCharsets.UTF_8).length;
  }

  @Test
  void controlCharactersAreRemovedFromAName() {
    assertThat(names("a\nb\r\tc\u0000d\u007fe\u0085f\u009f.png")).containsExactly("abcdef.png");
  }

  @Test
  void aNameWithNothingLeftIsCalledAttachment() {
    assertThat(names("", "\n\u0000")).containsExactly("attachment", "attachment (2)");
  }

  @Test
  void slashesAndOtherPrintableCharactersStay() {
    String name = "../a/b\\c 'd' \u2028é.txt";
    Attachments.Names names = Attachments.names(List.of(name), Set.of());
    assertThat(names.each()).containsExactly(name);
    assertThat(names.changed()).isNull();
  }

  @Test
  void aNameOverTheLimitIsCutAndKeepsItsExtension() {
    assertThat(names("x".repeat(296) + ".png")).containsExactly("x".repeat(251) + ".png");
    assertThat(names("x".repeat(255))).containsExactly("x".repeat(255));
  }

  @Test
  void aCutNeverSplitsACharacter() {
    // four bytes and a surrogate pair each: 62 of them are 248 bytes, one more would be 252
    String name = names("😀".repeat(80) + ".jpeg").getFirst();
    assertThat(name).isEqualTo("😀".repeat(62) + ".jpeg");
    assertThat(bytes(name)).isEqualTo(253);
    assertThat(names("é".repeat(200))).containsExactly("é".repeat(127));
  }

  @Test
  void anExtensionOfSixteenBytesIsKeptAndALongerOneIsNot() {
    String kept = "." + "e".repeat(15);
    assertThat(names("x".repeat(300) + kept)).containsExactly("x".repeat(239) + kept);
    assertThat(names("x".repeat(250) + "." + "e".repeat(16)))
        .containsExactly("x".repeat(250) + ".eeee");
  }

  @Test
  void aCutNameThatIsTakenIsNumberedWithinTheLimit() {
    String longName = "x".repeat(300) + ".png";
    assertThat(names(longName, longName))
        .containsExactly("x".repeat(251) + ".png", "x".repeat(247) + " (2).png");
    String longExtension = "a." + "e".repeat(253);
    assertThat(names(longExtension, longExtension))
        .containsExactly(longExtension, "a." + "e".repeat(249) + " (2)");
  }

  @Test
  void twoNamesThatAreEqualOnceCleanedAreBothKept() {
    Attachments.Names names = Attachments.names(List.of("a\n.png", "a.png"), Set.of());
    assertThat(names.each()).containsExactly("a.png", "a (2).png");
    assertThat(names.changed()).isEqualTo("had an attachment name that cannot be used as it is:"
        + " 'a\\n.png' is kept as 'a.png'; and had two attachments named 'a.png': the second is"
        + " kept as 'a (2).png'");
  }

  @Test
  void aNameThatOnlyCleaningMakesEqualToOneOnTheMessageDoesNotReplaceIt() {
    Attachments.Names names = Attachments.names(List.of("a\n.png", "\n"),
        Set.of("a.png", "attachment"));
    assertThat(names.each()).containsExactly("a (2).png", "attachment (2)");
    assertThat(names.changed()).isEqualTo("had 2 attachment names that cannot be used as they are:"
        + " 'a\\n.png' is kept as 'a (2).png', '\\n' is kept as 'attachment (2)'");
  }

  @Test
  void theExactNameOfOneOnTheMessageStillReplacesItBesideACleanedOne() {
    assertThat(Attachments.names(List.of("a\n.png", "a.png"), Set.of("a.png")).each())
        .containsExactly("a (2).png", "a.png");
  }

  @Test
  void aNumberGivenToAnEarlierOneIsNotANameThatAnotherHasOnceCleaned() {
    assertThat(names("a.png", "a.png", "a (2)\n.png"))
        .containsExactly("a.png", "a (3).png", "a (2).png");
  }

  /** The last character of two bytes and of three, and the first of three and of four. */
  @Test
  void theBytesOfEachCharacterAreCountedRight() {
    assertThat(names("\u07ff".repeat(200))).containsExactly("\u07ff".repeat(127));
    assertThat(names("\u0800".repeat(100))).containsExactly("\u0800".repeat(85));
    assertThat(names("\uffff".repeat(100))).containsExactly("\uffff".repeat(85));
    assertThat(names("\ud800\udc00".repeat(100))).containsExactly("\ud800\udc00".repeat(63));
  }

  @Test
  void aLongNewNameIsShortenedInTheLogLine() {
    String name = "x".repeat(200) + ".png";
    assertThat(Attachments.names(List.of(name, name), Set.of()).changed())
        .isEqualTo("had two attachments named '" + "x".repeat(40) + "…" + "x".repeat(35)
            + ".png': the second is kept as '" + "x".repeat(40) + "…" + "x".repeat(31)
            + " (2).png'");
  }

  @Test
  void aNewNameIsOnOneLineInTheLogLine() {
    assertThat(Attachments.names(List.of("a\u2028.png", "a\u2028.png"), Set.of()).changed())
        .isEqualTo("had two attachments named 'a\\u2028.png': the second is kept as"
            + " 'a\\u2028 (2).png'");
  }

  @Test
  void manyCleanedNamesAreCountedAndOnlyFiveListed() {
    Attachments.Names names = Attachments.names(Collections.nCopies(7, "\n"), Set.of());
    assertThat(names.changed()).startsWith("had 7 attachment names that cannot be used as they"
        + " are: '\\n' is kept as 'attachment', '\\n' is kept as 'attachment (2)', ")
        .contains("'attachment (5)' and others; and had several attachments");
  }
}
