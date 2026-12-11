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

## Pairing

One side listens (role *listen*: a path under `/bridge/` on the flows port, and its own address as the other side
reaches it); the other connects (role *connect*). On the side that makes the code, right-click any Bridge node of
the pairing in Operate › **Make pairing code** (it needs a Configure key): the code is shown once, only to you, valid
10 minutes and usable once; the server keeps only a hash of it, and the node log says only that one was made.
Paste it into the other side's pairing (*Pairing code*). An app always listens and makes its code in its own pairing
page; paste it on the Modcron side. **Unpair** (the same menu) drops the keys and the connection.

Every Bridge node's status line says its pairing's state: "Up: investor-site", "investor-site offline for 4 min, 120
waiting", or the words of a refusal (another protocol version, a key not paired).

## Build

Needs Java 26 or newer and Maven, with the Modcron Node API and the bridge library (`modcron-bridge-java`, `mvn
install`) in the local Maven repository: `mvn verify`. The proofs run on a stand-in engine until Node API 0.10 is
released (see [docs/adr/0001](docs/adr/0001-engine-pieces-behind-seams-until-node-api-0-10.md)); the number of
messages in the long run is `-Dbridge.messages=25000` (100,000 in all).

## Licence

Apache License 2.0; see [LICENSE](LICENSE) and [NOTICE](NOTICE).
