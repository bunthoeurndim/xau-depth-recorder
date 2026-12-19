#!/usr/bin/env python3
"""cTrader depth recorder: XAUUSD order book + spot quotes from Pepperstone
demo via Open API. Read-only (Account info scope); refuses live accounts;
never sends trading messages.

Credentials: $DATA_DIR/.credentials_ctrader (JSON, mode 0600) with
client_id, client_secret, access_token, refresh_token. Created only on
Naomi's explicit instruction. Access token auto-refreshes via refresh_token.

Output: $DATA_DIR/depth/depth_XAUUSD_<YYYY-MM-DD>.jsonl (UTC), one JSON object
per line: {"type":"depth","ts":ms,"bids":[[price,size],...],"asks":[...]}
or {"type":"spot","ts":ms,"bid":x,"ask":y}. Depth snapshots throttled to
10/sec; spot events logged as received.
"""
import json
import os
import sys
import time
import urllib.parse
import urllib.request
from datetime import datetime, timezone
from pathlib import Path

def _data_dir():
    if os.environ.get("DATA_DIR"):
        return Path(os.environ["DATA_DIR"]).expanduser()
    # Homedroid: phone Home is mounted at /mnt/homedroid in deployments;
    # launch env is frozen at creation, so detect it in code.
    if Path("/mnt/homedroid").is_dir():
        return Path("/mnt/homedroid/.xau-depth-recorder")
    return Path("~/.xau-depth-recorder").expanduser()


DATA_DIR = _data_dir()
CRED_PATH = DATA_DIR / ".credentials_ctrader"
OUT_DIR = DATA_DIR / "depth"
EXPECTED_DEMO_LOGIN = 5388428
VERSION = "1.7.14"
SYMBOL = "XAUUSD"
SNAPSHOT_MIN_INTERVAL = 0.1  # seconds between depth snapshots

from ctrader_open_api import Client, TcpProtocol, EndPoints, Protobuf
from ctrader_open_api.messages.OpenApiMessages_pb2 import (
    ProtoOAApplicationAuthReq, ProtoOAAccountAuthReq,
    ProtoOAGetAccountListByAccessTokenReq, ProtoOASymbolsListReq,
    ProtoOASubscribeSpotsReq, ProtoOASubscribeDepthQuotesReq)
from ctrader_open_api.messages.OpenApiModelMessages_pb2 import ProtoOAPayloadType
from twisted.internet import reactor

# --- VM egress goes through an HTTP CONNECT proxy; direct sockets fail TLS.
# Tunnel through it, then TLS to the cTrader endpoint, then hand the
# transport to the SDK protocol.
import base64
from twisted.internet import defer, protocol
from twisted.internet.ssl import optionsForClientTLS


class _ConnectBootstrap(protocol.Protocol):
    def __init__(self, endpoint, factory, result):
        self.endpoint, self.sdk_factory, self.result = endpoint, factory, result  # not .factory: buildProtocol overwrites that
        self.buf = b""

    def connectionMade(self):
        ep = self.endpoint
        lines = [f"CONNECT {ep.host}:{ep.port} HTTP/1.1",
                 f"Host: {ep.host}:{ep.port}"]
        if ep.proxy_auth:
            lines.append("Proxy-Authorization: Basic " + ep.proxy_auth)
        self.transport.write(("\r\n".join(lines) + "\r\n\r\n").encode())

    def dataReceived(self, data):
        self.buf += data
        if b"\r\n\r\n" not in self.buf:
            return
        head, rest = self.buf.split(b"\r\n\r\n", 1)
        if b" 200" not in head.split(b"\r\n")[0]:
            self.result.errback(RuntimeError(
                "proxy CONNECT failed: " + head[:120].decode(errors="replace")))
            self.transport.loseConnection()
            return
        log("proxy CONNECT ok")
        try:
            self._swap_in()
        except Exception:
            import traceback; traceback.print_exc()
            self.transport.loseConnection()

    def _swap_in(self):
        head, rest = self.buf.split(b"\r\n\r\n", 1)
        # Swap in the real protocol, upgrade to TLS, deliver any leftover.
        proto = self.sdk_factory.buildProtocol(self.transport.getPeer())
        # demo:5035 is TLS (verified handshake through proxy). Install
        # the real protocol first so startTLS wraps it and its immediate
        # heartbeat goes through the TLS layer.
        self.transport.protocol = proto
        self.transport.startTLS(optionsForClientTLS(self.endpoint.host))
        proto.makeConnection(self.transport)
        log(f"protocol installed: {type(proto).__name__}")
        if rest:
            proto.dataReceived(rest)
        if not self.result.called:
            self.result.callback(proto)

    def connectionLost(self, reason):
        log(f"bootstrap connection lost: {reason.getErrorMessage()}")
        if not self.result.called:
            self.result.errback(reason)


class _ProxyTLSEndpoint:
    def __init__(self, host, port):
        self.host, self.port = host, port
        proxy = os.environ.get("https_proxy") or os.environ.get("HTTPS_PROXY") or ""
        u = urllib.parse.urlparse(proxy)
        self.proxy_host, self.proxy_port = u.hostname, u.port or 3128
        self.proxy_auth = None
        if u.username:
            raw = f"{urllib.parse.unquote(u.username)}:{urllib.parse.unquote(u.password or '')}"
            self.proxy_auth = base64.b64encode(raw.encode()).decode()

    def connect(self, factory):
        result = defer.Deferred()
        boot_factory = protocol.ClientFactory()
        boot_factory.protocol = lambda: _ConnectBootstrap(self, factory, result)
        reactor.connectTCP(self.proxy_host, self.proxy_port, boot_factory)
        return result



def log(msg):
    print(f"[{datetime.now(timezone.utc).isoformat()}] {msg}", flush=True)


def load_creds():
    if not CRED_PATH.exists():
        raise SystemExit(f"credentials file missing: {CRED_PATH}")
    if oct(CRED_PATH.stat().st_mode)[-3:] != "600":
        log("WARNING: credentials file mode is not 600")
    return json.loads(CRED_PATH.read_text())


def save_creds(creds):
    CRED_PATH.write_text(json.dumps(creds))
    os.chmod(CRED_PATH, 0o600)


def refresh_token(creds):
    q = urllib.parse.urlencode({
        "grant_type": "refresh_token",
        "refresh_token": creds["refresh_token"],
        "client_id": creds["client_id"],
        "client_secret": creds["client_secret"],
    })
    url = f"https://openapi.ctrader.com/apps/token?{q}"
    with urllib.request.urlopen(url, timeout=30) as r:
        data = json.loads(r.read().decode())
    if "accessToken" not in data:
        raise RuntimeError(f"token refresh failed: {str(data)[:200]}")
    creds["access_token"] = data["accessToken"]
    if data.get("refreshToken"):
        creds["refresh_token"] = data["refreshToken"]
    save_creds(creds)
    log("access token refreshed")
    return creds


class Recorder:
    def __init__(self, creds):
        self.creds = creds
        self.client = None
        self.account_id = None
        self.symbol_id = None
        self.last_bid = self.last_ask = 0.0
        self.digits = 5  # XAUUSD raw 368387000 -> 3683.87000
        self.book = {}  # quote id -> (side, price_raw, size_raw)
        self.last_snapshot = 0.0
        self.counts = {"depth_events": 0, "snapshots": 0, "spots": 0}
        self.started_at = int(time.time() * 1000)
        self.recent = []  # 1/sec snapshots for dashboard heatmap (1h)
        self.last_recent = 0.0
        self.hi = self.lo = 0.0
        self.shadow = []          # open shadow signals
        self.shadow_done = []     # resolved, last 200
        self.last_shadow = {}     # rule -> ts, cooldown
        self.bunch_hist = []      # (ts, bunch) for shift detection
        self.last_event = time.time()
        self.out_fh = None
        self.out_day = None
        self.backoff = 5

    # ---------- shadow signals (paper only, never orders) ----------
    def shadow_tick(self, snap, mid, now):
        bids, asks = snap["bids"][:5], snap["asks"][:5]
        if len(bids) < 5 or len(asks) < 5:
            return
        # resolve open shadows: 5-min hold, $1.50 stop, $0.30 cost
        for sh in list(self.shadow):
            pnl = sh["dir"] * (mid - sh["entry"])
            if pnl <= -1.50 or now - sh["ts"] >= 300:
                sh["exit"] = mid
                sh["pnl"] = round(pnl - 0.30, 3)
                sh["held_s"] = int(now - sh["ts"])
                self.shadow.remove(sh)
                self.shadow_done.append(sh)
                self.shadow_done = self.shadow_done[-200:]
                try:
                    DATA_DIR.mkdir(parents=True, exist_ok=True)
                    with open(DATA_DIR / "shadow_journal.jsonl", "a") as f:
                        f.write(json.dumps(sh) + "\n")
                except Exception:
                    pass
        db = sum(mid - p for p, _ in bids) / 5
        da = sum(p - mid for p, _ in asks) / 5
        bunch = (da - db) / (da + db) if da + db else 0
        self.bunch_hist.append((now, bunch))
        self.bunch_hist = [(t, b) for t, b in self.bunch_hist if now - t <= 120]
        def fire(rule, direction, why):
            if now - self.last_shadow.get(rule, 0) < 300:
                return
            if any(sh["rule"] == rule for sh in self.shadow):
                return
            self.last_shadow[rule] = now
            self.shadow.append({"rule": rule, "dir": direction, "entry": mid,
                                "ts": now, "why": why})
            log(f"shadow {rule} {'LONG' if direction > 0 else 'SHORT'} @ {mid:.2f} {why}")
        # wall repulsion: mid within $0.35 of 1000-wall
        if mid - bids[-1][0] <= 0.35:
            fire("wall_bid", 1, f"wall {bids[-1][0]:.2f} dist {mid-bids[-1][0]:.2f}")
        if asks[-1][0] - mid <= 0.35:
            fire("wall_ask", -1, f"wall {asks[-1][0]:.2f} dist {asks[-1][0]-mid:.2f}")
        # bunching shift: bunch moved >0.15 in 60s
        old = [b for t, b in self.bunch_hist if 50 <= now - t <= 70]
        if old:
            shift = bunch - sum(old) / len(old)
            if shift >= 0.15:
                fire("bunch_up", 1, f"bunch {bunch:+.2f} shift {shift:+.2f}")
            elif shift <= -0.15:
                fire("bunch_dn", -1, f"bunch {bunch:+.2f} shift {shift:+.2f}")

    # ---------- output ----------
    def write(self, obj):
        day = datetime.now(timezone.utc).strftime("%Y-%m-%d")
        if day != self.out_day:
            if self.out_fh:
                self.out_fh.close()
            OUT_DIR.mkdir(parents=True, exist_ok=True)
            self.out_fh = open(OUT_DIR / f"depth_{SYMBOL}_{day}.jsonl", "a")
            self.out_day = day
        self.out_fh.write(json.dumps(obj) + "\n")
        self.out_fh.flush()

    def scale(self, raw):
        return raw / (10 ** self.digits)

    # ---------- connection flow ----------
    def connect(self):
        self.client = Client(EndPoints.PROTOBUF_DEMO_HOST,
                             EndPoints.PROTOBUF_PORT, TcpProtocol)
        if os.environ.get("https_proxy") or os.environ.get("HTTPS_PROXY"):
            # VM egress needs CONNECT-proxy + TLS; phone connects direct.
            self.client._machine._endpoint = _ProxyTLSEndpoint(
                EndPoints.PROTOBUF_DEMO_HOST, EndPoints.PROTOBUF_PORT)
        self.client.setConnectedCallback(self.on_connected)
        self.client.setDisconnectedCallback(self.on_disconnected)
        self.client.setMessageReceivedCallback(self.on_message)
        self.client.startService()

    def on_connected(self, client):
        log("connected to demo endpoint, authenticating app")
        self.backoff = 5
        req = ProtoOAApplicationAuthReq()
        req.clientId = self.creds["client_id"]
        req.clientSecret = self.creds["client_secret"]
        d = client.send(req)
        d.addErrback(self.on_error)

    def on_disconnected(self, client, reason):
        log(f"disconnected: {reason.getErrorMessage() if hasattr(reason, 'getErrorMessage') else reason}; service will reconnect")
        self.book.clear()

    def on_error(self, failure):
        log(f"request error: {failure.getErrorMessage()}")

    def send(self, req):
        d = self.client.send(req)
        d.addErrback(self.on_error)
        return d

    def on_message(self, client, message):
        self.last_event = time.time()
        self.wd_fails = 0
        payload = Protobuf.extract(message)
        ptype = message.payloadType
        if ptype == ProtoOAPayloadType.PROTO_OA_APPLICATION_AUTH_RES:
            log("app authenticated, listing accounts")
            req = ProtoOAGetAccountListByAccessTokenReq()
            req.accessToken = self.creds["access_token"]
            self.send(req)
        elif ptype == ProtoOAPayloadType.PROTO_OA_GET_ACCOUNTS_BY_ACCESS_TOKEN_RES:
            demos = [a for a in payload.ctidTraderAccount if not a.isLive]
            if not demos:
                log("ERROR: no demo account on this token; refusing to continue")
                reactor.stop()
                return
            chosen = next((a for a in demos
                           if a.traderLogin == EXPECTED_DEMO_LOGIN), demos[0])
            self.account_id = chosen.ctidTraderAccountId
            log(f"demo account selected: login {chosen.traderLogin} "
                f"(id {self.account_id}, live={chosen.isLive})")
            req = ProtoOAAccountAuthReq()
            req.ctidTraderAccountId = self.account_id
            req.accessToken = self.creds["access_token"]
            self.send(req)
        elif ptype == ProtoOAPayloadType.PROTO_OA_ACCOUNT_AUTH_RES:
            log("account authenticated, listing symbols")
            req = ProtoOASymbolsListReq()
            req.ctidTraderAccountId = self.account_id
            req.includeArchivedSymbols = False
            self.send(req)
        elif ptype == ProtoOAPayloadType.PROTO_OA_SYMBOLS_LIST_RES:
            sym = next((s for s in payload.symbol
                        if s.symbolName.upper() == SYMBOL), None)
            if sym is None:
                names = [s.symbolName for s in payload.symbol
                         if "XAU" in s.symbolName.upper() or "GOLD" in s.symbolName.upper()]
                log(f"ERROR: {SYMBOL} not found; gold-like symbols: {names}")
                reactor.stop()
                return
            self.symbol_id = sym.symbolId
            # digits come from symbol details; default 2, corrected on first
            # spot if price looks mis-scaled (logged for manual check)
            log(f"symbol {SYMBOL} id {self.symbol_id}; subscribing spots + depth")
            req = ProtoOASubscribeSpotsReq()
            req.ctidTraderAccountId = self.account_id
            req.symbolId.append(self.symbol_id)
            self.send(req)
            req = ProtoOASubscribeDepthQuotesReq()
            req.ctidTraderAccountId = self.account_id
            req.symbolId.append(self.symbol_id)
            self.send(req)
        elif ptype == ProtoOAPayloadType.PROTO_OA_SUBSCRIBE_SPOTS_RES:
            log("spots subscribed")
        elif ptype == ProtoOAPayloadType.PROTO_OA_SUBSCRIBE_DEPTH_QUOTES_RES:
            log("depth subscribed — recording")
        elif ptype == ProtoOAPayloadType.PROTO_OA_SPOT_EVENT:
            self.counts["spots"] += 1
            ts = payload.timestamp or int(time.time() * 1000)
            # Spot events may carry only bid or only ask; carry forward.
            if payload.bid:
                self.last_bid = self.scale(payload.bid)
            if payload.ask:
                self.last_ask = self.scale(payload.ask)
            self.write({"type": "spot", "ts": ts,
                        "bid": self.last_bid, "ask": self.last_ask})
        elif ptype == ProtoOAPayloadType.PROTO_OA_DEPTH_EVENT:
            self.counts["depth_events"] += 1
            for q in payload.newQuotes:
                if q.HasField("bid"):
                    self.book[q.id] = ("bid", q.bid, q.size)
                elif q.HasField("ask"):
                    self.book[q.id] = ("ask", q.ask, q.size)
            for qid in payload.deletedQuotes:
                self.book.pop(qid, None)
            now = time.time()
            if now - self.last_snapshot >= SNAPSHOT_MIN_INTERVAL and self.book:
                self.last_snapshot = now
                bids = sorted((v for v in self.book.values() if v[0] == "bid"),
                              key=lambda v: -v[1])[:10]
                asks = sorted((v for v in self.book.values() if v[0] == "ask"),
                              key=lambda v: v[1])[:10]
                self.counts["snapshots"] += 1
                snap = {"type": "depth", "ts": int(now * 1000),
                        "bids": [[self.scale(p), s] for _, p, s in bids],
                        "asks": [[self.scale(p), s] for _, p, s in asks]}
                self.write(snap)
                if now - self.last_recent >= 1.0:
                    self.last_recent = now
                    self.recent.append({"ts": snap["ts"], "bids": snap["bids"][:5],
                                        "asks": snap["asks"][:5]})
                    self.recent = self.recent[-3600:]
                    if snap["bids"] and snap["asks"]:
                        mid = (snap["bids"][0][0] + snap["asks"][0][0]) / 2
                        self.hi = max(self.hi, mid)
                        self.lo = mid if not self.lo else min(self.lo, mid)
                        self.shadow_tick(snap, mid, now)
        elif ptype == ProtoOAPayloadType.PROTO_OA_ERROR_RES:
            log(f"API error {payload.errorCode}: {payload.description}")
            if "TOKEN" in str(payload.errorCode).upper() or \
               "token" in str(payload.description).lower():
                try:
                    self.creds = refresh_token(self.creds)
                except Exception as e:
                    log(f"token refresh failed: {e}")
            try:
                self.client.stopService()
            except Exception:
                pass
        elif ptype == ProtoOAPayloadType.PROTO_OA_HEARTBEAT_EVENT:
            pass
        else:
            log(f"unhandled payload type {ptype}")

    def heartbeat(self):
        log(f"counts {self.counts} book_levels {len(self.book)}")
        reactor.callLater(300, self.heartbeat)

    def watchdog(self):
        # cTrader connection can die silently (counts frozen, process alive).
        # If no message for 180s, tear down and reconnect from scratch.
        stale = time.time() - self.last_event
        if stale > 180:
            self.wd_fails = getattr(self, "wd_fails", 0) + 1
            now = datetime.now(timezone.utc)
            market_open = now.weekday() < 4 or (now.weekday() == 4 and now.hour < 21) or (now.weekday() == 6 and now.hour >= 21)
            if self.wd_fails >= 3 and market_open:
                log("watchdog: 3 reconnects failed, exiting for container restart")
                os._exit(1)
            log(f"watchdog: no events for {stale:.0f}s, reconnecting")
            self.last_event = time.time()
            try:
                self.client.stopService()
            except Exception as e:
                log(f"watchdog stopService error: {e}")
            self.book.clear()
            reactor.callLater(5, self.connect)
        reactor.callLater(60, self.watchdog)



# --- tiny HTTP: /health and /data/<YYYY-MM-DD>.jsonl.gz (public quotes) ---
import gzip
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer


def start_http(rec):
    port = int(os.environ.get("PORT", "3001"))

    class H(BaseHTTPRequestHandler):
        def log_message(self, *a):
            pass

        def do_GET(self):
            self.path = self.path.split('?')[0]
            if self.path in ("/", "/index.html"):
                f = Path(__file__).resolve().parent / "dashboard.html"
                body = f.read_bytes() if f.exists() else b"dashboard missing"
                self.send_response(200)
                self.send_header("Content-Type", "text/html; charset=utf-8")
                self.end_headers()
                self.wfile.write(body)
            elif self.path == "/vela":
                f = Path(__file__).resolve().parent / "vela.html"
                body = f.read_bytes()
                self.send_response(200)
                self.send_header("Content-Type", "text/html; charset=utf-8")
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)
            elif self.path == "/lightweight-charts.js":
                f = Path(__file__).resolve().parent / "lightweight-charts.js"
                body = f.read_bytes() if f.exists() else b""
                self.send_response(200)
                self.send_header("Content-Type", "application/javascript")
                self.send_header("Cache-Control", "max-age=86400")
                self.end_headers()
                self.wfile.write(body)
            elif self.path == "/liquidation.json":
                f = Path(__file__).resolve().parent / "liquidation.json"
                body = f.read_bytes() if f.exists() else b"{}"
                self.send_response(200)
                self.send_header("Content-Type", "application/json")
                self.end_headers()
                self.wfile.write(body)
            elif self.path == "/shadow":
                done = rec.shadow_done
                by = {}
                for sh in done:
                    b = by.setdefault(sh["rule"], {"n": 0, "pnl": 0.0, "wins": 0})
                    b["n"] += 1; b["pnl"] = round(b["pnl"] + sh["pnl"], 2)
                    b["wins"] += 1 if sh["pnl"] > 0 else 0
                body = json.dumps({"open": rec.shadow, "done": len(done),
                                   "by_rule": by, "recent": done[-10:]}).encode()
                self.send_response(200)
                self.send_header("Content-Type", "application/json")
                self.end_headers()
                self.wfile.write(body)
            elif self.path == "/api/book":
                bids = sorted((v for v in rec.book.values() if v[0] == "bid"),
                              key=lambda v: -v[1])[:5]
                asks = sorted((v for v in rec.book.values() if v[0] == "ask"),
                              key=lambda v: v[1])[:5]
                body = json.dumps({
                    "ts": int(time.time() * 1000), "started_at": rec.started_at,
                    "bid": rec.last_bid, "ask": rec.last_ask,
                    "hi": rec.hi, "lo": rec.lo, "counts": rec.counts,
                    "bids": [[rec.scale(p), s] for _, p, s in bids],
                    "asks": [[rec.scale(p), s] for _, p, s in asks],
                    "recent": rec.recent,
                }).encode()
                self.send_response(200)
                self.send_header("Content-Type", "application/json")
                self.end_headers()
                self.wfile.write(body)
            elif self.path == "/health":
                body = json.dumps({
                    "status": "ok", "version": VERSION,
                    "counts": rec.counts, "book_levels": len(rec.book),
                    "last_bid": rec.last_bid, "last_ask": rec.last_ask,
                }).encode()
                self.send_response(200)
                self.send_header("Content-Type", "application/json")
                self.end_headers()
                self.wfile.write(body)
            elif self.path.startswith("/data/") and self.path.endswith(".jsonl.gz"):
                name = self.path[len("/data/"):-3]  # strip .gz
                f = OUT_DIR / name
                if "/" in name or not f.exists():
                    self.send_response(404); self.end_headers(); return
                data = gzip.compress(f.read_bytes())
                self.send_response(200)
                self.send_header("Content-Type", "application/gzip")
                self.send_header("Cache-Control", "no-store")
                self.end_headers()
                self.wfile.write(data)
            else:
                self.send_response(404); self.end_headers()

    srv = ThreadingHTTPServer(("0.0.0.0", port), H)
    threading.Thread(target=srv.serve_forever, daemon=True).start()
    log(f"http health/data on port {port}")


def main():
    if "--selftest" in sys.argv:
        req = ProtoOASubscribeDepthQuotesReq()
        req.ctidTraderAccountId = 1
        req.symbolId.append(41)
        print("selftest ok: messages construct, endpoint",
              EndPoints.PROTOBUF_DEMO_HOST, EndPoints.PROTOBUF_PORT)
        return
    creds = load_creds()
    rec = Recorder(creds)
    rec.connect()
    reactor.callLater(300, rec.heartbeat)
    reactor.callLater(60, rec.watchdog)
    start_http(rec)
    reactor.run()


if __name__ == "__main__":
    main()
