import os
import json as pyjson
import asyncio
from typing import Dict, Set
from sanic import Sanic, Request, html, json
from sanic.log import logger
from sanic.server.websockets.impl import WebsocketImplProtocol
from redis.asyncio import Redis

# --- Redis (async) ---
REDIS_URL = os.getenv("REDIS_URL", "redis://localhost:6379/0")

app = Sanic("buzzer")
app.ctx.rooms: Dict[str, Set[WebsocketImplProtocol]] = {}
app.ctx.redis: Redis | None = None


# ----------------------------- Utils -----------------------------
async def get_redis() -> Redis:
    if app.ctx.redis is None:
        app.ctx.redis = Redis.from_url(REDIS_URL, decode_responses=True)
    return app.ctx.redis


def room_key(room: str, key: str) -> str:
    return f"buzzer:room:{room}:{key}"


async def get_scores(room: str) -> Dict[str, int]:
    r = await get_redis()
    scores_data = await r.zrevrange(room_key(room, "scores"), 0, -1, withscores=True)
    scores = {name: int(score) for name, score in scores_data}
    return scores


async def broadcast(room: str, payload: dict):
    """Diffuse un message JSON à tous les sockets d'une salle."""
    payload_str = pyjson.dumps(payload)
    for ws in list(app.ctx.rooms.get(room, set())):
        try:
            await ws.send(payload_str)
        except Exception as e:
            logger.warning(f"La diffusion a échoué pour un client dans la salle {room}: {e}")
            try:
                await ws.close()
            except Exception as e3:
                print("e3", e3)
            app.ctx.rooms[room].discard(ws)


# ----------------------------- HTML Content -----------------------------
MOBILE_PAGE = open("mobile.html", "r", encoding="utf-8").read()
HOST_PANEL = open("host.html", "r", encoding="utf-8").read()


@app.get("/")
async def index(_: Request):
    return html(MOBILE_PAGE)


@app.get("/host")
async def host(_: Request):
    return html(HOST_PANEL)


@app.websocket("/ws")
async def ws_handler(request: Request, ws: WebsocketImplProtocol):
    room = (request.args.get("room") or "").strip().upper()
    user_id = (request.args.get("id") or "").strip() or os.urandom(4).hex()
    name = (request.args.get("name") or "Joueur").strip()[:24]
    is_host = request.args.get("host") == "1"

    if not room:
        await ws.send(pyjson.dumps({"type": "error", "error": "room_required"}))
        return await ws.close()

    app.ctx.rooms.setdefault(room, set()).add(ws)
    await broadcast(room, {"type": "joined", "user": {"id": user_id, "name": name}, "welcome": not is_host})
    r = await get_redis()
    scores = await get_scores(room)
    await ws.send(pyjson.dumps({"type": "score_update", "scores": scores}))

    try:
        while True:
            raw = await ws.recv()
            try:
                msg = pyjson.loads(raw)
            except Exception as e4:
                print("e4", e4)
                continue

            if msg.get("type") == "buzz":
                lock_key = room_key(room, "lock")
                lastbuzz = await r.get("lastbuzz")
                lastbuzz = lastbuzz == user_id
                if lastbuzz:
                    await ws.send(pyjson.dumps({"type": "locked_already_buzz", "by": {"id": "?", "name": "Toi"}}))
                    await asyncio.sleep(0.5)
                    await ws.send(pyjson.dumps({"type": "soft_reset", "by": {"id": "?", "name": "Toi"}}))
                else:
                    ok = await r.set(lock_key, pyjson.dumps({"id": user_id, "name": name}), nx=True, ex=60 * 10)
                    if ok and not lastbuzz:
                        await broadcast(room, {"type": "locked", "by": {"id": user_id, "name": name}})

                        await r.set("lastbuzz", user_id, nx=True, ex=10)

                        async def auto_reset():
                            await asyncio.sleep(6)
                            await r.delete(lock_key)
                            await broadcast(room, {"type": "reset"})

                        asyncio.create_task(auto_reset())
                    else:
                        try:
                            current = await r.get(lock_key)
                            holder = pyjson.loads(current) if current else None
                        except Exception:
                            holder = None
                        await ws.send(pyjson.dumps({"type": "locked", "by": holder or {"id": "?", "name": "Quelqu'un"}}))

            elif msg.get("type") == "init_score":
                player_name = msg.get("player_name")
                if player_name:
                    await r.zincrby(room_key(room, "scores"), 0, player_name)
                    scores = await get_scores(room)
                    await broadcast(room, {"type": "score_update", "scores": scores})
            elif msg.get("type") == "add_score" and is_host:
                player_name = msg.get("player_name")
                if player_name:
                    await r.zincrby(room_key(room, "scores"), 1, player_name)
                    scores = await get_scores(room)
                    await broadcast(room, {"type": "score_update", "scores": scores})

            elif msg.get("type") == "rem_score" and is_host:
                player_name = msg.get("player_name")
                if player_name:
                    await r.zincrby(room_key(room, "scores"), -1, player_name)
                    scores = await get_scores(room)
                    await broadcast(room, {"type": "score_update", "scores": scores})

            elif msg.get("type") == "reset" and is_host:
                await r.delete(room_key(room, "lock"))
                await broadcast(room, {"type": "reset"})

            elif msg.get("type") == "reset_scores" and is_host:
                await r.delete(room_key(room, "scores"))
                await broadcast(room, {"type": "score_update", "scores": {}})

            elif msg.get("type") == "host_ui":
                print("ok...")

    except Exception as e:
        logger.debug(f"WS fermé pour {name} dans {room}: {e}")
    finally:
        try:
            app.ctx.rooms.get(room, set()).discard(ws)
            if not app.ctx.rooms.get(room):
                app.ctx.rooms.pop(room, None)
        except Exception as e1:
            print("e1", e1)
        try:
            await ws.close()
        except Exception as e2:
            print("e2", e2)


@app.get("/api/health")
async def health(_):
    r = await get_redis()
    try:
        pong = await r.ping()
    except Exception as e:
        print("api health", e)
        pong = False
    return json({"status": "ok", "redis": bool(pong)})


# ----------------------------- Exécution -----------------------------
if __name__ == "__main__":
    app.run(host="0.0.0.0", port=1337, workers=1, debug=True)
