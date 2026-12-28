// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.bridge;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.Collections;
import java.util.List;
import java.util.Set;
import org.junit.jupiter.api.Test;

/** The free names given to attachments that arrive under one name. */
class AttachmentNamesTest {
  private static List<String> names(String... arrived) {
    return Attachments.names(List.of(arrived), Set.of()).each();
  }

  @Test
  void differentNamesStayAndNothingIsSaid() {
    Attachments.Names names = Attachments.names(List.of("a.png", "b.png"), Set.of());
    assertThat(names.each()).containsExactly("a.png", "b.png");
    assertThat(names.changed()).isNull();
  }

  @Test
  void theNumberGoesBeforeTheLastExtension() {
    assertThat(names("image.png", "image.png")).containsExactly("image.png", "image (2).png");
    assertThat(names("archive.tar.gz", "archive.tar.gz"))
        .containsExactly("archive.tar.gz", "archive.tar (2).gz");
  }

  @Test
  void aNameWithNoExtensionOrOnlyALeadingDotIsNumberedAtItsEnd() {
    assertThat(names("report", "report")).containsExactly("report", "report (2)");
    assertThat(names(".env", ".env")).containsExactly(".env", ".env (2)");
  }

  @Test
  void threeOfOneNameAreAllKeptInOrder() {
    Attachments.Names names = Attachments.names(List.of("a.txt", "a.txt", "a.txt"), Set.of());
    assertThat(names.each()).containsExactly("a.txt", "a (2).txt", "a (3).txt");
    assertThat(names.changed()).isEqualTo("had several attachments with the same name: 2 are kept under"
        + " new names: 'a (2).txt', 'a (3).txt'");
  }

  @Test
  void aNameThatAlreadyLooksNumberedKeepsItAlsoWhenItComesLater() {
    assertThat(names("x.png", "x.png", "x (2).png"))
        .containsExactly("x.png", "x (3).png", "x (2).png");
    assertThat(names("x (2).png", "x (2).png"))
        .containsExactly("x (2).png", "x (2) (2).png");
  }

  @Test
  void noNewNameIsOneTheMessageHasAlready() {
    assertThat(Attachments.names(List.of("x.png", "x.png"), Set.of("x.png", "x (2).png")).each())
        .containsExactly("x.png", "x (3).png");
  }

  @Test
  void upToFiveNewNamesAreAllListedAndASixthIsNot() {
    String five = "had several attachments with the same name: 5 are kept under new names: 'a (2)',"
        + " 'a (3)', 'a (4)', 'a (5)', 'a (6)'";
    assertThat(Attachments.names(Collections.nCopies(6, "a"), Set.of()).changed())
        .isEqualTo(five);
    assertThat(Attachments.names(Collections.nCopies(7, "a"), Set.of()).changed())
        .isEqualTo(five.replace(": 5 are", ": 6 are") + " and others");
  }

  @Test
  void aLongListOfNewNamesIsCutShortInTheLog() {
    Attachments.Names names = Attachments.names(Collections.nCopies(100, "a"), Set.of());
    assertThat(names.each()).doesNotHaveDuplicates().hasSize(100).endsWith("a (100)");
    assertThat(names.changed()).isEqualTo("had several attachments with the same name: 99 are kept under"
        + " new names: 'a (2)', 'a (3)', 'a (4)', 'a (5)', 'a (6)' and others");
  }
}
