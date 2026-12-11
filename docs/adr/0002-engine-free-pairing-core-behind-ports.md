# 0002 An engine-free pairing core behind ports, bound to the engine by thin adapters

**Status:** Accepted (11 Dec), on the Node API 0.10 review branches; supersedes [0001](0001-engine-pieces-behind-seams-until-node-api-0-10.md)

**Context:** The pairing (keys, codes, sending in order within the window, intake with ids kept 24 hours, state and
counts) is most of the plugin and most of its risk. The engine pieces it needs (a service endpoint and link, members,
messages brought in, offered again, the service's own secrets and folder, statusText, action answers) arrived in
Node API 0.10 over one day, in several shapes before the last.

**Decision:** The pairing's logic lives in `side/` and depends on no engine type beyond plain values: it reaches the
outside only through the port `SideHost` (members, hand over, offer again, status, own secrets, data folder, memory,
dialler, log). Nodes reach the running pairing through `Pairings` and show their line through `NodeLines`. The engine
binding is a set of thin adapters: `EngineSideHost` (one `View` over `EndpointHost` or `LinkHost`), `PairingEndpoint`
and `PairingLink`, `EngineDialler` (the engine's WebSocket client for the protocol's `Dialler`), `StatusPayload`,
`AnsweringCaller`, `PairingChoices`. A stand-in engine of the same shapes stays in the tests for the long, cutting
and restarting runs; a script drives two real servers through the Server API for the end-to-end proof.

Rejected: writing the pairing against the engine's types directly (each shape change would have reached the core);
compiling against a locally patched API (builds nowhere else); a `serve(json)` workaround (carries no attachments).

**Consequences:** The engine's shape changes reached only the adapters, and the port once (the dialler); the
pairing's logic that passed on the stand-in ran unchanged on the first real servers. The stand-in must follow the engine's shapes; where the two could differ (the history view,
recent messages after a restart) the real-server proof is the judge. Proven so far, and what is not yet tried: the
README's "What has been proven" section.
