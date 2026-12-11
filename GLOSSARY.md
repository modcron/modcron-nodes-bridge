# Glossary

The bridge's own words (side, pairing, pairing code, offer, event, call, acknowledgement, message id, app, server) are
defined in `modcron-bridge-java`'s GLOSSARY.md. Modcron's words (node, flow, inbox, service, trigger, reply connector)
in Modcron's. Terms only this plugin uses:

**Bridge pairing** — The service type holding one pairing: its role (listen or connect), its path or address, the
other side's pinned key and the last offers it gave. Nodes pick it by name.
_Avoid_: connection (in prose), link

**When offline** — The setting on Bridge Out and Bridge Call for a message to a side that is not connected: **Wait**
(stays in the inbox; Bridge Out's default), **Drop** (counted) or **Error** (error output in words; Bridge Call's
default).

**Message id on the wire** — A message's id as the other side sees it: made from this server's id, the pairing's name
and the message's id in the sending node's inbox, so it is the same each time the node gives the message again, also
after a restart, and the other side never takes it twice.

**Stand-in engine** — The test scope's stand-in for the engine pieces of Node API 0.10 (see
[docs/adr/0001](docs/adr/0001-engine-pieces-behind-seams-until-node-api-0-10.md)): pairings, members, inboxes with
messages handed back and offered again, a WebSocket listener for `/bridge/<path>`. Tests only.
_Avoid_: mock, fake engine
