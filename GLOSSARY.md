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
