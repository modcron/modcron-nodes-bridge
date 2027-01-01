# Modcron Bridge nodes

**Beta (0.x):** in the Modcron catalogue and pre-installed in the image. Tried server to server and with an app, each time on
one machine (see "What has been proven, and what not yet" below). Expect changes before 1.0.

**Requires** a Modcron server with Node API 0.17 or newer (action answers: Make pairing code hands the code back
only to whoever pressed it, and needs Configure; Unpair needs what changing a credential needs). A server with an
older Node API stays on Bridge 0.4.2.

A Modcron plugin that joins a Modcron server to another Modcron server, or to an app using
[Modcron Bridge for Java](https://github.com/modcron/modcron-bridge-java), by one paired, encrypted, reliable
connection. The protocol is written down in that repository (`docs/protocol.md`).

- **Bridge pairing** (a service): one pairing, listening or connecting, made with a pairing code.
- **Bridge In** (a trigger): something arrives from the other side; its reply connector answers a waiting call.
  With nothing connected there, a call is refused at once, and the caller is told so in words.
- **Bridge Out**: send to a name the other side takes; acknowledged before the next is sent. Until then the message
  stays in the node's inbox, saved across a restart. When the other side is offline: Wait, Drop or Error.
- **Bridge Call**: send and wait for the answer, which comes out of its output.
- **Bridge Status** (a trigger): the other side came up or went away.

The four nodes are in the Bridge group of the palette.

## Pairing

One side listens (role *listen*: a path under `/bridge/` on the flows port, and its own address as the other side
reaches it); the other connects (role *connect*). On the side that makes the code, right-click any Bridge node of
the pairing in Operate › **Make pairing code** (it needs a Configure key): the code is shown once, only to you, valid
10 minutes and usable once; the server keeps only a hash of it, and the node log says only that one was made.
Paste it into the other side's pairing (*Pairing code*). An app always listens and makes its code in its own pairing
page; paste it on the Modcron side. **Unpair** (the same menu) tells a connected other side, which unpairs too, then
drops the keys and the connection; it needs a key that may change credentials, as the server's secrets page does: a
Configure key, or while the server is locked down a whole-server key; a strictly locked-down server refuses it to
every key. A pairing the other side unpaired while connected drops its keys too and says so ("'investor-site'
unpaired this pairing: make a new pairing code to pair again"). An unpaired connecting pairing stops dialling until a
new code is made on it or pasted into it (it pairs again within seconds, with no restart); messages waiting in its
nodes' inboxes stay for the next pairing.

Every Bridge node's status line says its pairing's state: "Up: investor-site", "investor-site offline for 4 min, 120
waiting", or the words of a refusal (another protocol version, a key not paired). A pairing code that was already used or has
expired is said so, on the side that pasted it: "Pairing code already used or expired: make a new one on 'investor-site'
and paste it again". It is one status, not one per retry, and the node log says it too.

When the code's own time shows it has expired, this is said as soon as the code is pasted, without asking the other side,
and an earlier pairing is left as it was. The words give the code's expiry and this server's time ("This pairing code expired at 00:52 UTC by this server's clock (now 01:02 UTC); …"), so a server with a wrong clock can be seen: there is no grace time. Whether a code was already used only the other side knows: the code is taken,
and its refusal at the first connection is what the status and the node log say. Saving the code itself is always
accepted; read the status line of the pairing after pasting.

## Delivery

A message sent through Bridge Out or Bridge Call is **never lost** and **never taken twice while both servers run**:
it stays in the sending node's inbox (saved across a restart) until the other side acknowledges it, and the other
side keeps the ids it took for 24 hours, on disk, so a message sent again is answered "taken already". The id is on
disk as *being handed on* before the flow gets the message:

- when the disk refuses it (full), nothing is taken: the sender is told *busy* in words, keeps the message and sends
  it again later, and the node log says so once;
- when the server stops in the instant between handing the message to the flow and keeping it as taken, the flow
  may or may not have it, and the engine cannot be asked by the message's id: after the restart it is handed on
  **again**, tagged `bridge-maybe-twice=<its id>`, and the node log names it. **At most one repeat, with a known id;
  never a loss.** A flow that must not act twice can drop a second message with the same tag value.

## Build

Needs Java 26 or newer and Maven, with the Modcron Node API and the bridge library (`modcron-bridge-java`, `mvn
install`) in the local Maven repository: `mvn verify`. The jar carries the bridge protocol, moved under the plugin's
own package (`com.modcron.nodes.bridge.shaded.protocol`), as a server loads a plugin from its one jar. `mvn verify`
reads the built jar back (`PluginJarCheck`): its manifest says the plugin, Node API and bridge library versions.

The pairing's logic is free of the engine and reaches it through one port, `SideHost` (see
[docs/adr/0002](docs/adr/0002-engine-free-pairing-core-behind-ports.md)); `EngineSideHost` binds it to Node API 0.17.

### Building from source

The plugin's tests use the library's stand-in Modcron, from its tests jar, which is not published. Build the library
first: `mvn -DskipTests install` in modcron-bridge-java at the version in `modcron.bridge.version`, then `mvn verify`
here.

## What has been proven, and what not yet

**On a stand-in engine** (`mvn verify`, the whole test suite, `src/test/.../standin`): two servers bridged over real WebSockets
through a proxy cutting at random, each restarted mid-run, 25,000 messages (100,000 with `-Dbridge.messages`): none
lost, none twice, in order per name; half-open cuts; a full disk on either side (receiving: nothing taken, busy in words, then every message once; sending: goes on, says so); a stop while handing a message on (handed on again, marked, never lost); damaged and cut-off frames and a slow writer (each ending the link in words or holding it back, none lost, none twice); offline under Wait, Drop and Error; the sending server restarted with messages waiting and its pairing starting after its nodes; calls both ways; a 16 MiB
attachment; an attachment handed to the flow from the memory it is counted in, not copied; a message too large refused in words; a slow receiver and a switched-off Bridge In; a call into a Bridge In with nothing on its reply connector, refused at once; a newer protocol
refused in words; a server bridged to an app on the bridge library.

**On two Modcron servers on one machine** (`scripts/two-server-proof.py <server jar> <plugin jar> <work folder>`, both on
the loopback address, only the Server API):
the listening pairing at `/bridge/<path>`; Make pairing code refused to an Operate key and answering a Configure key,
the code in no log; pairing with the pasted code (keys pinned in the service's own secrets); a send; a call answered
through Bridge In's reply connector; with the listening server stopped, Error failing at once in words, Drop never
delivered, and three Wait sends delivered once each after its restart; the receiving server's message history
showing the hops the message made on the sending server; the connecting server restarted with messages waiting.

**With a Modcron server and an app on one machine** (Bridge plugin 0.7.6 with the server program of Modcron 26.12.0,
not its container image, the app on the bridge library 0.3.2, over `wss://` through a TLS proxy on the loopback
address): pairing; 1,000 messages each way and 20 calls, none lost and none twice; attachments of a few megabytes on
calls; Bridge Status's up and down lines; a message over the largest-message setting refused in words; a server with a
small memory holding back large calls in words; the Modcron server stopped for ten minutes with messages waiting; the
app stopped, and ended without a stop, during traffic; the proxy reloaded and restarted during traffic; a pairing kept
across a plugin update and a restart; an attachment of 100,000,000 bytes from the app, the same bytes on arrival. Over
`ws://` without the proxy: Unpair from either side.

**Not run:** two separate machines; a slow receiver holding back the sender; a call into a
Bridge In with nothing on its reply connector; a changed window setting; a listener other than the standard one; runs
longer than about ten minutes.

## Later

- **Exactly once across a hard kill**, through an external id the engine remembers (a message brought in with the
  sender's id, refused as a repeat by the engine itself), instead of the `bridge-maybe-twice` tag.

## Changes

- **Unreleased:** the plugin now carries the bridge protocol of Modcron Bridge for Java 0.4.0. The protocol version
  is the same as before, and the plugin has no new setting.
  - The goodbye that says why a side closes, or that it has unpaired, now reaches the other end also while this side
    is sending an attachment chunk after chunk. Before, it could be left out when sending took more than 1 second. One
    large JSON message already under way still goes first, so on a slow connection the goodbye can still be left out.
  - The connection's pings, their answers and the ending of a silent connection now start on ordinary threads, so
    they do not wait for virtual threads that are all in use. What the plugin or the server itself runs on virtual
    threads, such as closing the WebSocket, can still wait there.
  - A send that is under way as the connection ends now ends with it. Before, it could wait up to 45 seconds more if
    the send got no answer.
  - A side that closes is now told its own reason, also when the other side was quicker to close. Before, it could be
    told only that the connection closed.
  - A failure in the check for a silent other side no longer ends the checks, and a connecting pairing goes on
    dialling whatever fails.
  - A connecting side whose handshake does not decrypt now also says to check the address.
  Built on Modcron Bridge for Java 0.4.0 and Node API 0.17.0.
- **Bridge plugin 0.7.6:** When the server has no memory to send a message on to the other end, Bridge Status now says
  "the server has no memory to send now" instead of saying that the connection is closed. The connection is still
  ended and opened again, as before. A server that connects shows these words on a Modcron version with Node API 0.25;
  a server that listens shows them only from a later Modcron version, and until then says that the connection closed.
  Built on Modcron Bridge for Java 0.3.2 and Node API 0.17.0.
- **0.7.5:** A new pairing code that has already expired is now refused as soon as it is pasted, and an earlier
  pairing goes on as it was, also after a restart. Before, pasting such a code could end a working pairing. The words
  give the code's expiry and this server's time, so a wrong server clock can be seen. With no earlier pairing and no
  open code, the pairing says that it is unpaired, and why. When the other end refuses a code as already used or
  expired, the node log now says so too. When a newer connection replaces an open one, Bridge Status now says down,
  with the reason "replaced by a newer connection", and then up; before, it said up twice. An Unpair made while a
  connection is opening now reaches the other end, and that connection does not come up. Built on Modcron Bridge for
  Java 0.3.2 and Node API 0.17.0.
- **0.7.4:** An attachment name from an app or another server is now cleaned before it is put on the message: control
  characters are removed, an empty name becomes `attachment`, and a name over 255 bytes is cut (a short extension is
  kept); `/` stays. No message is refused because of a name. A name that only the cleaning makes equal to another one,
  also to one of a call's attachments in its answer, gets a free name, such as `a (2).png`. The node log says what was
  changed, in one line for each message. Names in log lines and in words sent to the other side are quoted, have their
  control characters written out and are at most 80 characters. Built on Modcron Bridge for Java 0.3.2 and Node API
  0.17.0.
- **0.7.3:** Two attachments with the same name, sent by an app in one message or in its answer to a call, are now
  both kept: a later one gets a free name, such as `image (2).png`, and the node log says so. Before, only the last one
  was kept and nothing was logged. Built on Modcron Bridge for Java 0.3.2 and Node API 0.17.0.
- **0.7.2:** A message refused because an attachment does not match its sha256 no longer ends the connection when it
  has a later attachment. Bridge Status's description names all four states. Built on Modcron Bridge for Java 0.3.2
  and Node API 0.17.0.
- **0.7.1:** Bridge In now uses less working memory while it counts the JSON of a large message, and works out a
  message's size once instead of twice. The figures it counts are the same as in 0.7.0. A message whose attachments
  the server can never hold is now refused as too large, so the other side gives it up instead of sending it again.
- **0.7.0:** Bridge In counts a message's JSON before it reads it: what its value would need is reserved in the
  server's working memory first, because a list of small records takes many times its text. When the server can
  never give that much, the other side is told the message is too large (it will never fit), in words, and gives it
  up instead of sending it again. When there is no room now, it is told so and sends the message again later. A
  message the flow can never take is told too large as well. Just after a connection opens, a send no longer fails
  for a name the other side took on while offline. Messages to one name that are refused for no room now wait
  together, with a wait that doubles between tries, instead of each message waiting on its own. A stop or a redeploy
  no longer hangs when a call is withdrawn while its connection is closing. A connecting pairing whose connection
  has gone silent connects again at once, instead of waiting up to 2 seconds for a close that never comes. Built on
  Modcron Bridge for Java 0.3.1 and Node API 0.17.0.

- **0.6.0:** An attachment that arrives is kept once, counted in the server's memory for messages, and handed to the
  flow as it was received, not copied again: a large attachment no longer ends a server with little memory. The
  largest message a pairing takes, when left empty, now follows what all the inboxes of the server can hold
  together, instead of 64 MB; a pairing where it is set keeps its value. A message over the limit is refused in words that say the
  limit, why, and the setting to raise. A call that could not be taken (no room, or refused for now) and was then
  given up by its caller no longer leaves its name answered busy until the next connection. Built on Modcron
  Bridge for Java 0.2.1 and Node API 0.17.0.

- **0.5.1:** A fix release. A connection whose handshake ends just as its pairing stops is now closed by Bridge
  itself too, not only by the server. A renamed server is called by its new name on the other side from its next
  connection, with no restart. When the other side has never connected, Bridge Out and Bridge Call say "the other
  side is offline", not "the other side (the other side) is offline". The tests now cover a call and a send into a
  Bridge In whose next node's inbox is full: both are held and each is taken once there is room. Built on Modcron
  Bridge for Java 0.2.1 and Node API 0.17.0.
- **0.5.0:** A call into a Bridge In with nothing connected to its reply connector is refused at once, and the
  caller is told so in words ("nothing is connected to the reply connector of 'orders'; this call gets no answer"),
  instead of waiting until its time runs out; a send is delivered as before. The four Bridge nodes are in the
  palette's own Bridge group. The jar's manifest says which Modcron Bridge for Java is inside
  (`Modcron-Bridge-Library-Version`). Built on Modcron Bridge for Java 0.2.1 and Node API 0.17; needs a server of
  Node API 0.17 or later; a server with an older Node API stays on 0.4.2.
- **0.4.2:** A fix release. A Bridge Status node no longer misses a state while the server is busy: when a state
  could not be taken in (the server holds as much as its memory allows, or the node is switched off or being
  deployed again), it was lost and the node kept showing the old one until the next change; now the latest state is
  offered again every second until the node takes it. The log says so once ("… offered again every second until it
  takes it") and once more when it gets through, however many states come in between. Building from source says to
  build the library first, since the plugin's tests use its stand-in Modcron. Built on Modcron Bridge for Java 0.2.1
  and Node API 0.13.0.
- **0.4.1:** A fix release. An Unpair is told to the other side every time: in 0.4.0 the other side sometimes heard
  only that the connection closed, kept its keys and dialled again, and both sides then said "not paired"; now the
  side that unpairs waits briefly (at most 2 seconds) for the other side to close, so the word gets through. A side
  that unpaired goes on saying "Unpaired here": a closing connection or a refused knock no longer replaces it with
  "not paired", and the same holds for an Unpair while a connection is being set up. An Unpair whose keys the server
  will not remove yet (its limit on secret writes holds them back) still ends the pairing, and the answer says
  "Unpaired here, but this side's keys are not removed yet: … Unpair again to remove them." Built on Modcron Bridge
  for Java 0.2.1 and Node API 0.13.0.
- **0.4.0:** A pairing code that was already used or has expired is said so, in words, on the side that pasted it
  (in its status line and in Bridge Status), once and not per retry. Unpair tells a connected other side, which
  unpairs too; a pairing the other side unpaired drops its keys and says so in its status line and in Bridge Status
  (state `unpaired`), also after a restart. An unpaired connecting pairing stops dialling until a new pairing code is
  made on it or pasted into it; messages waiting in its nodes' inboxes stay for the next pairing. An app is told of
  an unpairing from bridge library 0.2.0 on. A new pairing code pasted into a running connecting pairing (also through
  the Server API) pairs again within seconds, with no restart; what waits to be sent goes on the new pairing. A Bridge
  In added or removed while the pairing is up is offered, or no longer offered, to the other side within about two
  seconds (before, only after the pairing started again).
- **0.3.0:** Bridge In has an Arrival details setting: None (as before, and what a saved Bridge In without it
  means), In $bridge (a JSON object payload gets the key `$bridge` with name, pairing, from, call, id and at) or
  Wrapped (the payload becomes those, with what was sent under `payload`). Bridge Out and Bridge Call remove a
  top-level `$bridge` key before sending. Bridge In no longer warns when nothing is connected to its reply
  connector: most only take what a Bridge Out sends, and a caller that waits is told in words when its time runs
  out.
  A connecting pairing with no pairing code and no address yet shows "Not paired yet: paste a pairing code on this
  service, or make one here" instead of failing, and connects within a few seconds once the code is set.
- **0.2.0:** Unpair needs what changing a credential needs, so a locked-down server still lets a whole-server key
  unpair (a strictly locked-down one lets no key). Needs a server of Node API 0.13 or later.
- **0.1.2:** The jar carries the licence and notice in `META-INF`.
- **0.1.1:** Unpair needs a Configure key, as Make pairing code does; before, an Operate key could unpair.
  An Unpair the server refuses answers with the refusal, in words, and the pairing stays; before, it answered as
  done and only raised an alarm.

## Licence

Apache License 2.0; see [LICENSE](LICENSE) and [NOTICE](NOTICE).
