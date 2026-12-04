import asyncio
import json
import random
import string
from urllib.parse import urlparse
import websockets

parties = {}
party_connections = {}


def generate_code(length: int = 6) -> str:
    alphabet = string.ascii_uppercase + string.digits
    while True:
        code = "".join(random.choices(alphabet, k=length))
        if code not in parties:
            return code


def make_party_state(code: str, leader_name: str = "Ira Facet") -> dict:
    return {
        "type": "party_state",
        "code": code,
        "maxSlots": 6,
        "members": [
            {
                "id": "leader-1",
                "name": leader_name,
                "role": "LEADER",
                "isCompanion": False,
            }
        ],
    }


async def broadcast_party(code: str, sockets_in_party: set):
    party = parties.get(code)
    if not party:
        return
    payload = json.dumps(
        {
            "type": "party_updated",
            "code": code,
            "maxSlots": 6,
            "members": party["members"],
        },
        ensure_ascii=False,
    )
    dead = []
    for ws in sockets_in_party:
        try:
            await ws.send(payload)
        except Exception:
            dead.append(ws)
    for ws in dead:
        sockets_in_party.discard(ws)


async def handle_client(websocket):
    raw_path = ""
    if getattr(websocket, "request", None) is not None:
        raw_path = getattr(websocket.request, "path", "") or ""
    elif getattr(websocket, "path", None) is not None:
        raw_path = getattr(websocket, "path", "") or ""

    path = urlparse(raw_path).path
    if path != "/party-socket":
        await websocket.close(code=1008, reason="Expected /party-socket")
        return

    current_code = None

    try:
        async for raw_message in websocket:
            try:
                msg = json.loads(raw_message)
            except json.JSONDecodeError:
                await websocket.send(
                    json.dumps({"type": "error", "message": "Invalid JSON"}, ensure_ascii=False)
                )
                continue

            action = msg.get("type") or msg.get("action") or ""

            if action in ("create_expedition", "create_party", "create"):
                code = generate_code(6)
                leader_name = msg.get("leaderName") or "Ira Facet"
                parties[code] = make_party_state(code, leader_name)
                party_connections.setdefault(code, set()).add(websocket)
                current_code = code

                await websocket.send(
                    json.dumps(
                        {
                            "type": "expedition_created",
                            "code": code,
                            "maxSlots": 6,
                            "members": parties[code]["members"],
                        },
                        ensure_ascii=False,
                    )
                )
                await broadcast_party(code, party_connections[code])

            elif action in ("join_expedition", "join_party", "join"):
                code = str(msg.get("code", "")).strip().upper()
                party = parties.get(code)
                if not party:
                    await websocket.send(
                        json.dumps(
                            {"type": "error", "code": code, "message": "Expedition code not found"},
                            ensure_ascii=False,
                        )
                    )
                    continue

                if len(party["members"]) >= 6:
                    await websocket.send(
                        json.dumps(
                            {"type": "error", "code": code, "message": "Party is full (6/6)"},
                            ensure_ascii=False,
                        )
                    )
                    continue

                member_name = msg.get("playerName") or f"Exile #{len(party['members']) + 1}"
                party["members"].append(
                    {
                        "id": f"player-{len(party['members']) + 1}",
                        "name": member_name,
                        "role": "MEMBER",
                        "isCompanion": False,
                    }
                )
                party_connections.setdefault(code, set()).add(websocket)
                current_code = code
                await broadcast_party(code, party_connections[code])

            elif action in ("recruit_companion", "add_companion", "companion"):
                code = str(msg.get("code") or current_code or "").strip().upper()
                if not code or code not in parties:
                    code = generate_code(6)
                    parties[code] = make_party_state(code)
                    party_connections.setdefault(code, set()).add(websocket)
                    current_code = code

                party = parties[code]
                if len(party["members"]) >= 6:
                    await websocket.send(
                        json.dumps(
                            {"type": "error", "code": code, "message": "Party is full (6/6)"},
                            ensure_ascii=False,
                        )
                    )
                    continue

                companion_index = sum(1 for m in party["members"] if m.get("isCompanion")) + 1
                party["members"].append(
                    {
                        "id": f"companion-{companion_index}",
                        "name": msg.get("companionName") or f"Pathkeeper Companion #{companion_index}",
                        "role": "COMPANION",
                        "isCompanion": True,
                    }
                )
                await broadcast_party(code, party_connections[code])

            else:
                await websocket.send(
                    json.dumps(
                        {"type": "error", "message": f"Unknown action: {action}"},
                        ensure_ascii=False,
                    )
                )

    finally:
        if current_code and current_code in party_connections:
            party_connections[current_code].discard(websocket)


async def main():
    host = "localhost"
    port = 8765
    print(f"Party WebSocket server running on ws://{host}:{port}/party-socket")
    async with websockets.serve(handle_client, host, port):
        await asyncio.Future()


if __name__ == "__main__":
    asyncio.run(main())
