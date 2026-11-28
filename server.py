"""Mimitos Online - servidor del parque (FastAPI + WebSockets).

Uso:
    pip install fastapi "uvicorn[standard]"
    uvicorn server:app --host 0.0.0.0 --port 8000
Luego abrí http://localhost:8000 (sirve mimitos_online.html desde esta misma carpeta).

El servidor es la autoridad de las carreras (posiciones, ritmo de toques y ganador).
Las monedas y objetos viven en el navegador de cada jugador: no hay cuentas ni base de datos,
así que la economía NO es a prueba de trampas (ver README del chat).
"""
import asyncio
import json
import os
import re
import secrets
import time

from fastapi import FastAPI, WebSocket, WebSocketDisconnect
from fastapi.responses import FileResponse, PlainTextResponse

HERE = os.path.dirname(os.path.abspath(__file__))
app = FastAPI()

EMOTES = {"👋", "💗", "🎉", "😴", "🍎"}
STAKE_ITEMS = {"apple", "carrot", "steak", "cake", "pizza", "pill", "syrup"}
ROOM_RE = re.compile(r"^[A-Z0-9]{1,8}$")
COL_RE = re.compile(r"^#[0-9a-f]{6}$")
ID_RE = re.compile(r"^[a-z0-9]{2,10}$")
KINDS = {"race", "tug", "reflex"}
MAX_PLAYERS = 12
MAX_STAKE = 500
rooms = {}  # code -> {player_id: Player}


def ci(v, lo, hi, d=0):
    try:
        v = int(v)
    except (TypeError, ValueError):
        return d
    return max(lo, min(hi, v))


def cf(v, lo, hi, d=0.0):
    try:
        v = float(v)
    except (TypeError, ValueError):
        return d
    if v != v:
        return d
    return max(lo, min(hi, v))


def clean_pet(p):
    p = p if isinstance(p, dict) else {}
    eq = {}
    raw = p.get("eq") if isinstance(p.get("eq"), dict) else {}
    for slot, item in list(raw.items())[:6]:
        if isinstance(slot, str) and isinstance(item, str) and ID_RE.match(item) and re.match(r"^[a-z]{2,10}$", slot):
            eq[slot] = item
    col = p.get("col") if isinstance(p.get("col"), str) and COL_RE.match(p.get("col")) else "#ffb3c7"
    return {"sp": ci(p.get("sp"), 0, 7), "col": col, "st": ci(p.get("st"), 0, 3), "eq": eq}


def clean_stake(s):
    if not isinstance(s, dict):
        return None
    if s.get("k") == "c":
        v = ci(s.get("v"), 0, MAX_STAKE, -1)
        return {"k": "c", "v": v} if v >= 0 else None
    if s.get("k") == "i" and s.get("v") in STAKE_ITEMS:
        return {"k": "i", "v": s["v"]}
    return None


class Player:
    def __init__(self, ws, room, name, pet, lvl, sk, coins):
        self.ws = ws
        self.id = secrets.token_hex(4)
        self.room = room
        self.name = name
        self.pet = pet
        self.lvl = lvl
        self.sk = sk
        self.coins = coins
        self.x, self.y = 20 + secrets.randbelow(60), 60 + secrets.randbelow(30)
        self.e, self.en = "", 0
        self.busy = False
        self.pend = None  # (challenger_id, stake)
        self.race = None
        self.last_move = 0.0

    def public(self):
        return {"id": self.id, "name": self.name, "pet": self.pet, "lvl": self.lvl,
                "x": round(self.x, 1), "y": round(self.y, 1), "e": self.e, "busy": self.busy}


async def send(p, obj):
    try:
        await p.ws.send_text(json.dumps(obj))
    except Exception:
        pass


async def broadcast(code, obj=None):
    room = rooms.get(code, {})
    msg = obj or {"t": "players", "list": [q.public() for q in room.values()]}
    await asyncio.gather(*(send(q, msg) for q in list(room.values())))


@app.get("/")
async def index():
    path = os.path.join(HERE, "mimitos_online.html")
    if not os.path.exists(path):
        return PlainTextResponse("Falta mimitos_online.html junto a server.py", status_code=404)
    return FileResponse(path, media_type="text/html")


@app.websocket("/ws")
async def ws_endpoint(ws: WebSocket):
    await ws.accept()
    pl = None
    try:
        while True:
            raw = await ws.receive_text()
            if len(raw) > 2000:
                continue
            try:
                m = json.loads(raw)
            except ValueError:
                continue
            if not isinstance(m, dict):
                continue
            if pl is None:
                if m.get("t") == "join":
                    pl = await join(ws, m)
                    if pl is None:
                        await ws.close()
                        return
                continue
            await handle(pl, m)
    except WebSocketDisconnect:
        pass
    except Exception:
        pass
    finally:
        if pl:
            await leave(pl)


async def join(ws, m):
    code = str(m.get("room", "PARQUE")).upper()
    if not ROOM_RE.match(code):
        code = "PARQUE"
    room = rooms.setdefault(code, {})
    if len(room) >= MAX_PLAYERS:
        await ws.send_text(json.dumps({"t": "err", "m": "La sala está llena"}))
        return None
    sk_in = m.get("sk") if isinstance(m.get("sk"), dict) else {}
    sk = {k: ci(sk_in.get(k), 1, 99, 1) for k in ("spd", "str", "agi")}
    name = re.sub(r"[<>&\"']", "", str(m.get("name", "Mimi"))).strip()[:12] or "Mimi"
    p = Player(ws, code, name, clean_pet(m.get("pet")), ci(m.get("lvl"), 1, 99, 1), sk, ci(m.get("coins"), 0, 10**7))
    room[p.id] = p
    await send(p, {"t": "welcome", "id": p.id, "room": code})
    await broadcast(code)
    return p


async def leave(p):
    if p.race:
        p.race["abort"] = True
    room = rooms.get(p.room)
    if room is not None:
        room.pop(p.id, None)
        if not room:
            rooms.pop(p.room, None)
        else:
            await broadcast(p.room)


async def clear_emote(p, n):
    await asyncio.sleep(2.5)
    if p.en == n and p.e:
        p.e = ""
        await broadcast(p.room)


async def expire(p, cid):
    await asyncio.sleep(20)
    if p.pend and p.pend[0] == cid:
        p.pend = None


async def handle(p, m):
    t = m.get("t")
    room = rooms.get(p.room, {})
    if t == "move":
        now = time.monotonic()
        if now - p.last_move < 0.15 or p.busy:
            return
        p.last_move = now
        p.x, p.y = cf(m.get("x"), 3, 97, p.x), cf(m.get("y"), 50, 92, p.y)
        await broadcast(p.room)
    elif t == "emote":
        if m.get("e") in EMOTES:
            p.e = m["e"]
            p.en += 1
            await broadcast(p.room)
            asyncio.create_task(clear_emote(p, p.en))
    elif t == "chal":
        target = room.get(m.get("to"))
        stake = clean_stake(m.get("stake"))
        kind = m.get("kind") if m.get("kind") in KINDS else "race"
        p.coins = ci(m.get("coins"), 0, 10**7, p.coins)
        if not target or target is p or not stake:
            return await send(p, {"t": "err", "m": "Desafío inválido"})
        if p.busy or target.busy or target.pend:
            return await send(p, {"t": "err", "m": "Ese jugador está ocupado"})
        if stake["k"] == "c" and stake["v"] > p.coins:
            return await send(p, {"t": "err", "m": "No tenés esas monedas"})
        target.pend = (p.id, stake, kind)
        asyncio.create_task(expire(target, p.id))
        await send(target, {"t": "chal", "from": p.id, "name": p.name, "stake": stake, "kind": kind})
    elif t == "acc":
        pend, p.pend = p.pend, None
        if not pend or pend[0] != m.get("id"):
            return
        ch = room.get(pend[0])
        if not ch:
            return
        if not m.get("ok"):
            return await send(ch, {"t": "declined"})
        p.coins = ci(m.get("coins"), 0, 10**7, p.coins)
        stake, kind = pend[1], pend[2]
        if ch.busy or p.busy:
            return await send(p, {"t": "err", "m": "Alguien ya está compitiendo"})
        if stake["k"] == "c" and stake["v"] > p.coins:
            await send(ch, {"t": "declined"})
            return await send(p, {"t": "err", "m": "No tenés esas monedas"})
        asyncio.create_task(run_duel(ch, p, stake, kind))
    elif t == "tap":
        r = p.race
        if not r:
            return
        now = time.monotonic()
        r["tok"][p.id] = min(3.0, r["tok"][p.id] + (now - r["last"][p.id]) * 12)
        r["last"][p.id] = now
        if r["tok"][p.id] < 1 or not r["go"]:
            return
        r["tok"][p.id] -= 1  # tope ~12 toques por segundo
        k = r["kind"]
        if k == "race":
            r["tq"][p.id] += 1
        elif k == "tug":
            sign = 1 if p is r["a"] else -1
            r["rope"] = max(0.0, min(100.0, r["rope"] + sign * (1.2 + p.sk["str"] * 0.04 + p.sk["agi"] * 0.02)))
        elif k == "reflex":
            if r["phase"] == "wait":
                r["fs"] = p.id  # salida en falso
            elif r["phase"] == "sig" and not r["hit"]:
                r["hit"] = p.id


async def both(a, b, obj):
    await send(a, obj)
    await send(b, obj)


async def run_duel(a, b, stake, kind):
    ids = (a.id, b.id)
    now = time.monotonic()
    r = {"kind": kind, "a": a, "go": False, "abort": False, "pos": {i: 0.0 for i in ids}, "tq": {i: 0 for i in ids},
         "tok": {i: 3.0 for i in ids}, "last": {i: now for i in ids}, "rope": 50.0, "phase": "", "hit": None, "fs": None}
    a.busy = b.busy = True
    a.race = b.race = r
    await broadcast(a.room)
    await both(a, b, {"t": "start", "ids": list(ids), "names": [a.name, b.name], "pets": [a.pet, b.pet],
                      "stake": stake, "kind": kind})
    winner = None
    try:
        for n in (3, 2, 1):
            await both(a, b, {"t": "cd", "n": n})
            await asyncio.sleep(1)
            if r["abort"]:
                return
        r["go"] = True
        await both(a, b, {"t": "go"})
        if kind == "race":
            winner = await duel_race(a, b, r)
        elif kind == "tug":
            winner = await duel_tug(a, b, r)
        else:
            winner = await duel_reflex(a, b, r)
        if r["abort"]:
            winner = None
    finally:
        a.busy = b.busy = False
        a.race = b.race = None
        await both(a, b, {"t": "end", "w": winner})
        if a.room in rooms:
            await broadcast(a.room)


async def duel_race(a, b, r):
    t0, dt = time.monotonic(), 0.05
    while time.monotonic() - t0 < 45 and not r["abort"]:
        await asyncio.sleep(dt)
        for q in (a, b):
            base = 8 + q.sk["spd"] * 0.35 + q.sk["str"] * 0.12
            taps, r["tq"][q.id] = r["tq"][q.id], 0
            r["pos"][q.id] = min(100.0, r["pos"][q.id] + base * dt + taps * (1.1 + q.sk["agi"] * 0.03))
        await both(a, b, {"t": "prog", "p": {i: round(v, 1) for i, v in r["pos"].items()}})
        if max(r["pos"].values()) >= 100:
            break
    return max((a.id, b.id), key=lambda i: r["pos"][i])


async def duel_tug(a, b, r):
    t0 = time.monotonic()
    while time.monotonic() - t0 < 20 and not r["abort"]:
        await asyncio.sleep(0.1)
        await both(a, b, {"t": "prog", "rope": round(r["rope"], 1)})
        if r["rope"] >= 100 or r["rope"] <= 0:
            break
    if r["rope"] == 50:
        return secrets.choice((a.id, b.id))
    return a.id if r["rope"] > 50 else b.id


async def duel_reflex(a, b, r):
    score = {a.id: 0, b.id: 0}
    for _ in range(7):
        if r["abort"]:
            return None
        r["phase"], r["hit"], r["fs"] = "wait", None, None
        await both(a, b, {"t": "wait"})
        end = time.monotonic() + 2 + secrets.randbelow(3000) / 1000
        while time.monotonic() < end and not r["fs"] and not r["abort"]:
            await asyncio.sleep(0.02)
        w = None
        if r["fs"]:
            w = b.id if r["fs"] == a.id else a.id
        elif not r["abort"]:
            r["phase"] = "sig"
            await both(a, b, {"t": "sig"})
            end = time.monotonic() + 3
            while time.monotonic() < end and not r["hit"] and not r["abort"]:
                await asyncio.sleep(0.01)
            w = r["hit"]
        r["phase"] = ""
        await both(a, b, {"t": "round", "w": w})
        if w:
            score[w] += 1
            if score[w] >= 2:
                return w
        await asyncio.sleep(1.2)
    if score[a.id] == score[b.id]:
        return None
    return max(score, key=score.get)
