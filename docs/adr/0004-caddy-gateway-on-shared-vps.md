# ADR 0004: Caddy gateway in the stack, adapted to a shared VPS

- Status: accepted
- Date: 2026-09-22

## Context

The serving stack uses Caddy as its entry point. The VPS that hosts the project already
runs a host-level Caddy bound to ports 80 and 443 for other production applications, and
ports 2019, 3000, 8080, 9090 and 9093 are in use on loopback.

## Decision

Keep a Caddy service inside the compose stack as the project's gateway:

- it routes `/api/*` to the API and everything else to the web app;
- it serves plain HTTP with `auto_https` and the admin API off;
- compose publishes it only on `127.0.0.1:${GATEWAY_PORT:-18080}`, never on `0.0.0.0`
  and never on 80/443.

The host-level Caddy remains the only public TLS terminator. Stage 1 does not change
`/etc/caddy/Caddyfile`; public exposure will be a separate host-level site block pointing
at the loopback gateway, configured in Stage 8.

This adapts the deployment to the existing host; the application architecture is
unchanged.

## Consequences

- Zero interference with the existing host services; the stack is reachable only from
  the VPS itself (or via an SSH tunnel) until Stage 8.
- The same compose file works on a dedicated host by changing only the published port.
- Two Caddy configurations exist; their roles are documented in
  `docs/architecture/overview.md`.
