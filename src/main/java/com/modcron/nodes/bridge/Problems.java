// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.bridge;

import com.modcron.node.Problem;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;

/** The draft check's words for Bridge nodes. */
final class Problems {
  private Problems() {}

  static List<Problem> pairing(String pairing) {
    List<Problem> problems = new ArrayList<>();
    if (pairing == null || pairing.isBlank()) {
      problems.add(Problem.error("pairing", "Choose the Bridge pairing."));
    }
    return problems;
  }

  static List<Problem> sender(String pairing, String to, String whenOffline) {
    List<Problem> problems = pairing(pairing);
    if (to == null || to.isBlank()) {
      problems.add(Problem.error("to", "Choose the name on the other side to send to."));
    }
    if (whenOffline != null && !whenOffline.isBlank()
        && !List.of("wait", "drop", "error").contains(whenOffline.strip().toLowerCase(Locale.ROOT))) {
      problems.add(Problem.error("whenOffline", "Choose wait, drop or error."));
    }
    return problems;
  }

  static List<Problem> call(String pairing, String to, String whenOffline, Duration timeLimit) {
    List<Problem> problems = sender(pairing, to, whenOffline);
    if (timeLimit != null && (timeLimit.isNegative() || timeLimit.isZero())) {
      problems.add(Problem.error("timeLimit", "The time limit is longer than zero."));
    }
    return problems;
  }
}
