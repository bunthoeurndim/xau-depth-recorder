# XAU/USD depth recorder — Homedroid edition

Records the XAUUSD order book (Level II depth, 5 bid + 5 ask levels)
and spot quotes from a Pepperstone cTrader **demo** account via the
Spotware Open API. Read-only ("Account info" scope): the code contains
no trading messages and refuses live accounts.

Separate deployment from the XAU demo watcher — own repo, own process,
own data dir. Never run two recorders writing the same data dir.

## How it works

- Connects to `demo.ctraderapi.com:5035` (TLS), authenticates the app,
  selects the demo account (login 5388428), subscribes XAUUSD spots +
  depth quotes.
- Writes `$DATA_DIR/depth/depth_XAUUSD_<YYYY-MM-DD>.jsonl` (UTC):
  `{"type":"depth","ts":ms,"bids":[[price,size],...],"asks":[...]}`
  snapshots throttled to 10/sec, plus `{"type":"spot",...}` events.
- Access token auto-refreshes via the refresh token.
- HTTP on `$PORT` (default 3001): `GET /health` (counts, book levels,
  last bid/ask — no credentials), `GET /data/depth_XAUUSD_<date>.jsonl.gz`
  (gzipped daily file; public market quotes only).

## Credentials

`$DATA_DIR/.credentials_ctrader` (JSON, mode 0600), created by hand on
the phone — never in this repo:

```json
{"client_id": "...", "client_secret": "...",
 "access_token": "...", "refresh_token": "..."}
```

## Homedroid deployment

1. Deployments → New deployment → From Git, repo
   `bunthoeurndim/xau-depth-recorder`, branch `main`.
   Turn ON "Redeploy when the branch changes".
2. Env: `DATA_DIR` optional (default `~/.xau-depth-recorder`, outside
   the code dir so redeploys don't wipe data). `PORT` is passed by
   Homedroid.
3. Put `.credentials_ctrader` in `$DATA_DIR` on the phone, then start
   the deployment and check `/health` shows counts rising.

Note: if `https_proxy` is set in the environment, the recorder tunnels
through that HTTP CONNECT proxy first (needed on the Muse VM); on the
phone it connects directly.
