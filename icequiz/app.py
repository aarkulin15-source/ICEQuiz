#!/usr/bin/env python3
"""
ICEQuiz – single-process HTTP + WebSocket server
  Local:  python app.py  →  http://localhost:8080
  Deploy: set PORT env var (Render/Railway do this automatically)
"""
from aiohttp import web
import aiohttp
import asyncio, json, random, os, pathlib, socket

HERE = pathlib.Path(__file__).parent
PORT = int(os.environ.get("PORT", 8080))


def _get_local_ip():
    def _is_lan(ip):
        return (ip.startswith("192.168.") or
                ip.startswith("10.") or
                any(ip.startswith(f"172.{i}.") for i in range(16, 32)))
    try:
        candidates = []
        for info in socket.getaddrinfo(socket.gethostname(), None, socket.AF_INET):
            ip = info[4][0]
            if _is_lan(ip):
                candidates.append(ip)
        if candidates:
            # Prefer 192.168.x.x, then anything else in the LAN range
            for ip in candidates:
                if ip.startswith("192.168."):
                    return ip
            return candidates[0]
    except Exception:
        pass
    # Fallback UDP trick
    try:
        s = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        s.connect(("8.8.8.8", 80))
        ip = s.getsockname()[0]
        s.close()
        return ip
    except Exception:
        return "localhost"


# ── Game state ────────────────────────────────────────────────
games   = {}   # pin -> game dict
ws_meta = {}   # id(ws) -> {pin, role, pid?}


def _pin():
    while True:
        p = str(random.randint(100000, 999999))
        if p not in games:
            return p


async def _send(ws, msg):
    try:
        await ws.send_json(msg)
    except Exception:
        pass


async def _bcast(game, msg, exclude=None):
    targets = []
    if game["host"] and game["host"] is not exclude:
        targets.append(game["host"])
    for p in game["players"].values():
        if p["ws"] is not exclude:
            targets.append(p["ws"])
    await asyncio.gather(*[_send(ws, msg) for ws in targets], return_exceptions=True)


async def _push_players(game):
    if not game["host"]:
        return
    await _send(game["host"], {
        "type":    "players_update",
        "players": [p["name"] for p in game["players"].values()],
    })


async def _start_question(game):
    for p in game["players"].values():
        p["answered"] = False
    q = game["quiz"][game["current_q"]]
    await _bcast(game, {
        "type":  "question",
        "index": game["current_q"],
        "total": len(game["quiz"]),
        "q":     q["q"],
        "opts":  q["opts"],
        "time":  q["time"],
    })
    if game.get("timer_task"):
        game["timer_task"].cancel()
    pin = game["pin"]
    qi  = game["current_q"]
    game["timer_task"] = asyncio.create_task(_q_timer(pin, qi, q["time"]))


async def _q_timer(pin, qi, secs):
    await asyncio.sleep(secs)
    game = games.get(pin)
    if game and game["state"] == "question" and game["current_q"] == qi:
        await _reveal(game)


async def _reveal(game):
    game["state"] = "reveal"
    q = game["quiz"][game["current_q"]]
    scores = sorted(
        [{"name": p["name"], "score": p["score"]} for p in game["players"].values()],
        key=lambda x: -x["score"],
    )
    await _bcast(game, {
        "type":        "reveal",
        "correct_idx": q["correct"],
        "scores":      scores,
    })


# ── WebSocket endpoint ────────────────────────────────────────
async def ws_handler(request):
    ws = web.WebSocketResponse()
    await ws.prepare(request)

    try:
        async for msg in ws:
            if msg.type == aiohttp.WSMsgType.TEXT:
                try:
                    data = json.loads(msg.data)
                except Exception:
                    continue
                t = data.get("type")

                if t == "create_game":
                    pin = _pin()
                    games[pin] = {
                        "pin": pin, "host": ws, "players": {},
                        "quiz": data.get("quiz", []),
                        "state": "lobby", "current_q": 0, "timer_task": None,
                    }
                    ws_meta[id(ws)] = {"pin": pin, "role": "host"}
                    local_ip = _get_local_ip()
                    await _send(ws, {"type": "game_created", "pin": pin,
                                     "local_url": f"http://{local_ip}:{PORT}"})

                elif t == "join_game":
                    pin  = data.get("pin", "").strip()
                    name = (data.get("name") or "Player").strip()[:20]
                    game = games.get(pin)
                    if not game:
                        await _send(ws, {"type": "error", "msg": "Game not found. Check the PIN."})
                        continue
                    if game["state"] != "lobby":
                        await _send(ws, {"type": "error", "msg": "This game has already started."})
                        continue
                    pid = id(ws)
                    game["players"][pid] = {
                        "ws": ws, "name": name,
                        "score": 0, "streak": 0, "answered": False,
                    }
                    ws_meta[pid] = {"pin": pin, "role": "player", "pid": pid}
                    await _send(ws, {"type": "joined", "name": name, "pin": pin})
                    await _push_players(game)

                elif t == "start_game":
                    meta = ws_meta.get(id(ws))
                    if not meta or meta["role"] != "host":
                        continue
                    game = games.get(meta["pin"])
                    if not game or game["state"] != "lobby":
                        continue
                    game["state"] = "question"
                    await _start_question(game)

                elif t == "answer":
                    meta = ws_meta.get(id(ws))
                    if not meta or meta["role"] != "player":
                        continue
                    game = games.get(meta["pin"])
                    if not game or game["state"] != "question":
                        continue
                    pid    = meta["pid"]
                    player = game["players"].get(pid)
                    if not player or player["answered"]:
                        continue
                    idx       = data.get("idx")
                    time_left = max(0, data.get("time_left", 0))
                    q         = game["quiz"][game["current_q"]]
                    correct   = idx == q["correct"]
                    pts = 0
                    if correct:
                        # Speed bonus: 1000 pts for instant → ~50 pts at last second
                        pts = max(50, round(1000 * (time_left / q["time"])))
                        player["streak"] += 1
                        if player["streak"] > 1:
                            pts = round(pts * (1 + 0.1 * min(player["streak"] - 1, 5)))
                        player["score"] += pts
                    else:
                        player["streak"] = 0
                    player["answered"] = True
                    await _send(ws, {
                        "type": "answer_result",
                        "correct": correct, "pts": pts, "total": player["score"],
                    })
                    if game["players"] and all(p["answered"] for p in game["players"].values()):
                        if game["timer_task"]:
                            game["timer_task"].cancel()
                        await _reveal(game)

                elif t == "next_question":
                    meta = ws_meta.get(id(ws))
                    if not meta or meta["role"] != "host":
                        continue
                    game = games.get(meta["pin"])
                    if not game or game["state"] != "reveal":
                        continue
                    game["current_q"] += 1
                    if game["current_q"] >= len(game["quiz"]):
                        game["state"] = "ended"
                        scores = sorted(
                            [{"name": p["name"], "score": p["score"]}
                             for p in game["players"].values()],
                            key=lambda x: -x["score"],
                        )
                        await _bcast(game, {"type": "game_over", "scores": scores})
                    else:
                        game["state"] = "question"
                        await _start_question(game)

            elif msg.type in (aiohttp.WSMsgType.ERROR, aiohttp.WSMsgType.CLOSE):
                break
    finally:
        meta = ws_meta.pop(id(ws), None)
        if not meta:
            return ws
        game = games.get(meta["pin"])
        if not game:
            return ws
        if meta["role"] == "host":
            await _bcast(game, {"type": "host_left"}, exclude=ws)
            if game.get("timer_task"):
                game["timer_task"].cancel()
            games.pop(meta["pin"], None)
        else:
            game["players"].pop(meta.get("pid"), None)
            if game["state"] == "lobby":
                await _push_players(game)
    return ws


# ── Static file handler ───────────────────────────────────────
async def index_handler(request):
    return web.FileResponse(HERE / "index.html")


# ── App ───────────────────────────────────────────────────────
app = web.Application()
app.router.add_get("/ws", ws_handler)
app.router.add_get("/", index_handler)
app.router.add_static("/", HERE, show_index=False)

if __name__ == "__main__":
    print(f"\n  ICEQuiz is running!")
    print(f"  Local:   http://localhost:{PORT}")
    print(f"  Network: http://{_get_local_ip()}:{PORT}  (share with players on same WiFi)\n")
    web.run_app(app, host="0.0.0.0", port=PORT, print=None)
