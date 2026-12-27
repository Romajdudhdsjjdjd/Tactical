"""Bodycam Polygon: два ігрові сервери (кімнати) через WebSocket.
Гравець -> сервер: [i32 кому][u8 канал][u8 режим][дані]
Сервер -> гравець: [i32 від кого][u8 канал][u8 режим][дані]  (0 = службове)"""
import os
import struct
from aiohttp import web, WSMsgType

MAX_PLAYERS = 8
HEAD = struct.Struct("<iBB")
rooms = {"1": {}, "2": {}}      # кімната -> {номер: WebSocket}
next_id = 2


async def send(ws, sender, channel, mode, data):
    try:
        await ws.send_bytes(HEAD.pack(sender, channel, mode) + data)
    except Exception:
        pass


async def control(ws, what, other):
    # 1 - твій номер, 2 - зайшов, 3 - вийшов
    await send(ws, 0, 0, 2, struct.pack("<Bi", what, other))


async def play(request):
    global next_id
    players = rooms.get(request.match_info["room"])
    if players is None:
        raise web.HTTPNotFound()
    ws = web.WebSocketResponse(heartbeat=20, max_msg_size=20000)
    await ws.prepare(request)
    if len(players) >= MAX_PLAYERS:
        await ws.close()
        return ws
    if 1 not in players:
        pid = 1
    else:
        pid, next_id = next_id, next_id + 1
    others = list(players.items())
    players[pid] = ws
    await control(ws, 1, pid)
    for other, o in others:
        await control(ws, 2, other)
        await control(o, 2, pid)
    try:
        async for msg in ws:
            if msg.type != WSMsgType.BINARY or len(msg.data) < HEAD.size:
                continue
            target, channel, mode = HEAD.unpack_from(msg.data)
            data = msg.data[HEAD.size:]
            for other, o in list(players.items()):
                if other == pid or (target > 0 and other != target) or (target < 0 and other == -target):
                    continue
                await send(o, pid, channel, mode, data)
    finally:
        if players.get(pid) is ws:
            del players[pid]
            for o in list(players.values()):
                await control(o, 3, pid)
            if pid == 1:        # вийшов головний - кімната звільняється
                left = list(players.values())
                players.clear()
                for o in left:
                    await o.close()
    return ws


async def status(request):
    return web.json_response({room: len(p) for room, p in rooms.items()})


app = web.Application()
app.add_routes([web.get("/", status), web.get("/{room}", play)])

if __name__ == "__main__":
    web.run_app(app, port=int(os.environ.get("PORT", 10000)))
