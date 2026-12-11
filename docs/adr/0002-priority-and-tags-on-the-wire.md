# 0002 Priority and tags on the wire

**Status:** Proposed (inferred — confirm)

**Context:** Modcron's priority runs 0 (most urgent) to 9, default 5; its tags are a set of words. The protocol carries
an integer priority (default 0) and tags as an object of strings. An app on the bridge library sends priority 0.

**Decision:** Priority on the wire is `5 − p`: higher is more urgent, and Modcron's default is the wire's default 0;
coming in, it is `5 − wire`, clamped to 0..9. A tag goes out as a key with an empty value; coming in, a key with an
empty value is the tag, any other is `key=value`. Rejected: sending Modcron's number as it is (an app's default 0 would
arrive as Modcron's most urgent).

**Consequences:** A round trip between two servers keeps priority and tags unchanged.
