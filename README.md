# routly-fleet-live

Public GitHub Actions fleet: **1 master + 4 workers = 5 concurrent jobs**.

## Public endpoint

`https://4001-agq4alrarlf6s6xhwpxatcx63y.instabox.tech/v1`

The Instabox machine runs a reverse proxy on port `4001` to the GitHub-hosted
master at `http://bore.pub:20003`. The master routes `/v1/*` to the four
GitHub workers. No model traffic is served by the Instabox host itself.

## Run

Actions → **Fleet Live (1 master + 4 workers)** → Run workflow.

The master job:

1. Starts `fleet/master.mjs` on port `8443`.
2. Opens a bore tunnel on fixed port `20003`.
3. Verifies the Instabox public URL reaches it.

Each worker job:

1. Installs OpenCode CLI `1.19.6`.
2. Starts the `fleet/server.mjs` gateway pool on port `8787`.
3. Opens its own bore tunnel.
4. Registers its public bore URL with the master.

## Client config

```json
{
  "baseURL": "https://4001-agq4alrarlf6s6xhwpxatcx63y.instabox.tech/v1",
  "apiKey": "unused",
  "model": "deepseek-v4.1-flash-free"
}
```

Models are listed at:

```bash
curl -s https://4001-agq4alrarlf6s6xhwpxatcx63y.instabox.tech/v1/models
```

## Instabox proxy

`instabox/proxy.mjs` is the reverse proxy running on the Instabox machine:

```bash
PORT=4001 UPSTREAM=http://bore.pub:20003 node instabox/proxy.mjs
```

## Layout

- `fleet/master.mjs` — public node registry and `/v1` router.
- `fleet/server.mjs` — per-worker OpenCode gateway pool.
- `fleet/node-agent.mjs` — worker registration/heartbeat.
- `instabox/proxy.mjs` — Instabox entrypoint to the GitHub master.
- `.github/workflows/fleet-live.yml` — 5-job workflow.
