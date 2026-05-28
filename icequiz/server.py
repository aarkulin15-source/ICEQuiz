#!/usr/bin/env python3
"""
ICEQuiz – real-time WebSocket game server
Usage: python server.py
"""
try:
    import websockets
except ImportError:
    import subprocess, sys
    print("Installing websockets…")
    subprocess.check_call([sys.executable, "-m", "pip", "install", "websockets>=12"])
    import websockets

import asyncio, json, random

games   = {}   # pin -> game dict
ws_meta = {}   # id(ws) -> {pin, role, pid?}


def _pin():
    while True:
        p = str(random.randint(100000, 999999))
        if p not in games:
            return p


async def _send(ws, msg):
    try:
        await ws.send(json.dumps(msg))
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


async def handler(ws):
    try:
        async for raw in ws:
            try:
                data = json.loads(raw)
            except Exception:
                continue
            t = data.get("type")

            # ── Host creates game ──────────────────────────────────
            if t == "create_game":
                pin = _pin()
                games[pin] = {
                    "pin":        pin,
                    "host":       ws,
                    "players":    {},
                    "quiz":       data.get("quiz", []),
                    "state":      "lobby",
                    "current_q":  0,
                    "timer_task": None,
                }
                ws_meta[id(ws)] = {"pin": pin, "role": "host"}
                await _send(ws, {"type": "game_created", "pin": pin})

            # ── Player joins ───────────────────────────────────────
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

            # ── Host starts game ───────────────────────────────────
            elif t == "start_game":
                meta = ws_meta.get(id(ws))
                if not meta or meta["role"] != "host":
                    continue
                game = games.get(meta["pin"])
                if not game or game["state"] != "lobby":
                    continue
                if not game["players"]:
                    await _send(ws, {"type": "error", "msg": "Need at least one player to start."})
                    continue
                game["state"] = "question"
                await _start_question(game)

            # ── Player submits answer ──────────────────────────────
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
                correct   = (idx == q["correct"])
                pts = 0
                if correct:
                    pts = round(500 + 500 * (time_left / q["time"]))
                    player["streak"] += 1
                    if player["streak"] > 1:
                        pts = round(pts * 1.1)
                    player["score"] += pts
                else:
                    player["streak"] = 0
                player["answered"] = True
                await _send(ws, {
                    "type":    "answer_result",
                    "correct": correct,
                    "pts":     pts,
                    "total":   player["score"],
                })
                # Auto-reveal if all players have answered
                if all(p["answered"] for p in game["players"].values()):
                    if game["timer_task"]:
                        game["timer_task"].cancel()
                    await _reveal(game)

            # ── Host advances to next question ─────────────────────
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

    except websockets.exceptions.ConnectionClosed:
        pass
    finally:
        meta = ws_meta.pop(id(ws), None)
        if not meta:
            return
        game = games.get(meta["pin"])
        if not game:
            return
        if meta["role"] == "host":
            await _bcast(game, {"type": "host_left"}, exclude=ws)
            if game.get("timer_task"):
                game["timer_task"].cancel()
            games.pop(meta["pin"], None)
        else:
            game["players"].pop(meta.get("pid"), None)
            if game["state"] == "lobby":
                await _push_players(game)


async def main():
    print("ICEQuiz WebSocket server listening on ws://0.0.0.0:3457")
    print("Players should open: http://<this-machine-ip>:3456")
    async with websockets.serve(handler, "0.0.0.0", 3457):
        await asyncio.Future()


if __name__ == "__main__":
    asyncio.run(main())
