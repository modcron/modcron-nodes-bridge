# Glossary

The bridge's own words (side, pairing, pairing code, offer, event, call, acknowledgement, message id, app, server) are
defined in `modcron-bridge-java`'s GLOSSARY.md. Modcron's words (node, flow, inbox, service, trigger, reply connector)
in Modcron's. Terms only this plugin uses:

**Arrival details** — What a Bridge In can add to a message that arrives: the name it was sent to, the pairing's
name, who sent it (`from`: app or server, and the other side's name), whether it is a call, the Bridge message's id
and its arrival time. Chosen per Bridge In: **None** (default; the payload arrives as sent), **In $bridge** (a JSON
object payload gets the key `$bridge`; any other payload arrives as sent) or **Wrapped** (the payload becomes the
details, with what was sent under `payload`). Bridge Out and Bridge Call remove a top-level `$bridge` key from an
object payload before sending, so it never goes back.
_Avoid_: metadata, envelope

**Bridge pairing** — The service type holding one pairing: its role (listen or connect), its path or address, the
other side's pinned key and the last offers it gave. Nodes pick it by name.
_Avoid_: connection (in prose), link

**Unpaired (pairing)** — **Unpaired** is the bridge library's word for a side that holds no pairing. A Bridge pairing is
unpaired, not failed, in three cases; its state word is "unpaired" in all three. A connecting pairing with neither an address
nor a pairing code yet says "Not paired yet: paste a pairing code on this service, or make one here", and connects on
its own, within a few seconds, when a code or address is set; no reset or new deploy. A pairing unpaired here, or by the
other side (it tells this side while the two are connected), says who unpaired it ("'investor-site' unpaired this
pairing: make a new pairing code to pair again"), also after a restart; a connecting one stops dialling until a new code
is made on it or pasted into it (a pasted code pairs again within seconds, with no restart), and messages waiting in
its nodes' inboxes stay for the next pairing. A pairing with no other side and no open code of its own, into which a new code is pasted that has already expired, says so ("This pairing code expired at … by this server's clock…") until another code is pasted or made; a connecting one does not dial meanwhile. A paired side whose other side is away is down, not unpaired.
_Avoid_: waiting, down, failed (for a pairing only missing its code, or whose keys are gone)

**When offline** — The setting on Bridge Out and Bridge Call for a message to a side that is not connected: **Wait**
(stays in the inbox; Bridge Out's default), **Drop** (counted) or **Error** (error output in words; Bridge Call's
default).

**Message id on the wire** — A message's id as the other side sees it: made from this server's id, the pairing's name
and the message's id in the sending node's inbox, so it is the same each time the node gives the message again, also
after a restart, and the other side never takes it twice.

**Side** (in this plugin's code) — One running pairing's logic (`side/`), free of the engine; it reaches the outside
only through the port `SideHost` (see [docs/adr/0002](docs/adr/0002-engine-free-pairing-core-behind-ports.md)).

**Engine adapter** — The thin code that binds `SideHost` and the nodes' seams to Node API 0.10: `EngineSideHost`,
`PairingEndpoint`, `PairingLink`, `EngineDialler` and their helpers. Nothing else in the plugin names an engine
service type.
_Avoid_: glue (in prose), bridge (it is the product's name)

**Stand-in engine** — The test scope's stand-in for the engine pieces of Node API 0.10: pairings, members, inboxes
with messages handed back and offered again, a WebSocket listener for `/bridge/<path>`. It carries the long, cutting
and restarting runs; the two-server proof judges where it and the engine could differ. Tests only.
_Avoid_: mock, fake engine

**Two-server proof** — `scripts/two-server-proof.py`: two Modcron servers on one machine (loopback address) with the plugin jar, driven only through the
Server API (pairing, send, call, offline under Wait, Drop and Error across a restart); both stopped in every case.

**Pairing code (as kept)** — Made by Make pairing code (a Configure action) and handed to the one who asked alone, as a
secret answer; the making side keeps only its expiry and a hash of its token, in the service's own secrets. Once spent,
the hash is kept 24 hours, so a second paste is told "already used or has expired".
