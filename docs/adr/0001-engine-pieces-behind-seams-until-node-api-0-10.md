# 0001 The pairing runs behind seams until the engine pieces of Node API 0.10 land

**Status:** Superseded by [0002](0002-engine-free-pairing-core-behind-ports.md) once the 0.10 adapters were written and proven on two real servers (11 Dec)

**Context:** The plugin needs engine pieces that Node API 0.10 brings: a service that keeps one outbound connection
(a link) or takes WebSockets under a claimed prefix (`/bridge/<path>`), `NodeHost.service` to reach the running one,
`TriggerHost.newMessage(Incoming)`, `Member.offerAgain()`, `statusText`, live choices from the running service, the
server id, and the service host's own secrets and data folder. Their shapes are agreed; they are being built.

**Decision:** The pairing's own logic (`side`: keys, sending, intake, state) depends only on `SideHost`, which mirrors
the agreed service host and its members. Nodes reach the running side through `Pairings` and show their line through
`NodeLines`, two small seams that become `host.service(...)` and `host.statusText(...)`. Tests run the plugin on a
stand-in engine of the agreed shapes (`src/test/.../standin`), over real WebSockets, against two stand-in servers and
an app on the bridge library. Each seam is replaced as its piece lands, and the proofs run again on real servers.
Rejected: compiling against a locally patched Node API (it builds nowhere else, and is a patched API in all but name).

**Consequences:** Until 0.10 the plugin loads on a server but its pairings do not run (the nodes say so in words).
The adapters that bind `SideHost` to the engine are written when the pieces land, and are small.
