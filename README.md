# Modcron Bridge nodes

**Work in progress: not released, not usable yet.**

A Modcron plugin that joins a Modcron server to another Modcron server, or to an app using
[Modcron Bridge for Java](https://github.com/modcron/modcron-bridge-java), by one paired, encrypted, reliable
connection. The protocol is written down in that repository (`docs/protocol.md`).

- **Bridge pairing** (a service): one pairing, listening or connecting, made with a pairing code.
- **Bridge In** (a trigger): something arrives from the other side; its reply connector answers a waiting call.
- **Bridge Out**: send to a name the other side takes; acknowledged before the next is sent. Until then the message
  stays in the node's inbox, saved across a restart. When the other side is offline: Wait, Drop or Error.
- **Bridge Call**: send and wait for the answer, which comes out of its output.
- **Bridge Status** (a trigger): the other side came up or went away.

## Build

Needs Java 26 or newer and Maven, with the Modcron Node API in the local Maven repository: `mvn verify`.

## Licence

Apache License 2.0; see [LICENSE](LICENSE) and [NOTICE](NOTICE).
