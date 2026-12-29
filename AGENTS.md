# AGENTS.md

Read first: [GLOSSARY.md](GLOSSARY.md), the protocol in `modcron-bridge-java` (`docs/protocol.md`), [docs/adr/](docs/adr/).

- **This repository is public.** No internal host names, people, chat, private ticket numbers, build-machine paths or
  credentials. Commits are authored `Modcron <noreply@modcron.com>`.
- Use the glossary's words (and Modcron's: node, flow, inbox, service, trigger); add a term in the same change.
- Build and test: `mvn verify`. Linters at zero warnings; no suppression lists.
- Tests are reliability and load tests with valid input against your own servers: the stand-in engine's
  (`src/test/.../standin`) for the long, cutting and restarting runs, and `scripts/two-server-proof.py` on two Modcron
  servers on one machine.
