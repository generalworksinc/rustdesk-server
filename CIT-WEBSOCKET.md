# WebSocket registration (patch on top of rustdesk-server)

This branch lets a RustDesk client that can only reach the server over HTTPS (port 443) stay
registered and receive connection requests. Such a client runs with `allow-websocket=Y`, so it
registers over the WebSocket port (`port + 2`) behind a reverse proxy instead of over UDP.
Upstream hbbs answers a RegisterPk on a stream with NOT_SUPPORT and only ever delivers
requests to a peer by UDP, so the peer shows as offline.

What changes, only for the WebSocket port:

- A RegisterPk received over WebSocket is checked exactly as over UDP (id length, IP rate
  limit, uuid and key). On success the peer is reached through that connection.
- hbbs sends an empty frame every 10 seconds on a registration connection. The client's
  empty reply renews the registration, so the peer stays online without sending RegisterPk
  again. Nothing else on that connection renews it.
- PunchHole, FetchLocalAddr and RequestRelay for such a peer go over its registration
  connection, never by UDP.
- A registration belongs to one connection. When that connection closes, the peer goes
  offline and is no longer routed to. A newer registration on another connection, or over
  UDP, is not undone by the old connection closing.
- X-Real-IP is read only when the connection comes from loopback (the local reverse proxy).
  X-Forwarded-For is not read.

The plain TCP port still refuses RegisterPk, and the UDP path is unchanged.

`tests/ws_registration.rs` runs the built hbbs and checks each point above.

Licence: AGPL-3.0, as upstream.

## Branches and releases

- `master` mirrors upstream `rustdesk/rustdesk-server` and never carries our commits.
- `gw-master` is our line: upstream plus our patches. Changes reach it by pull request from a
  topic branch (`cit/<topic>`).
- To follow upstream, sync `master` (`gh repo sync generalworksinc/rustdesk-server --branch master`),
  then merge `master` into `gw-master` through a pull request so CI runs the tests on the result.
  Merge rather than rebase, so released tags stay in the history of `gw-master`.
- CI runs the tests on pull requests to `gw-master` and on pushes to `gw-master`. Topic branches
  get them once their pull request is open.
- A release is made by hand: run the `cit-hbbs` workflow on `gw-master` with the tag to create
  (`cit-<upstream version>-ws<n>`, e.g. `gh workflow run cit-hbbs --ref gw-master -f tag=cit-1.1.17-ws3`).
  It runs the tests, builds only the static arm64 hbbs our server runs, creates the tag on that
  commit and publishes the binary with its sha256. Pushing a tag builds nothing.
- Upstream's `build.yaml` (every platform and Docker images) is disabled in this fork.
