"""e2e_test.py -- 4 个模拟客户端跑完整一局，验证 WS 协议全链路

不调用 LLM，发言用预置通用句（避开任何词库词）。验证：
match_success -> deal_card -> round_start -> request_action(speech) ->
speech_broadcast -> phase_change(vote) -> request_action(vote) -> vote_ack ->
vote_result -> ... -> game_over
"""
import asyncio
import json
import random
import websockets

URL = "ws://127.0.0.1:18000/ws"

GENERIC = [
    "我想到的这个东西挺有意思的，大家应该都接触过",
    "说起来这玩意儿还挺常见的，不算特别稀奇",
    "这个嘛，我觉得还挺有特点的，不太好形容",
    "让我想想，这个东西确实有点意思，挺常见的",
    "感觉这个东西日常里偶尔会碰到，不算陌生",
]

results = {"game_over": 0, "errors": []}
transcript = []


async def client(idx: int):
    async with websockets.connect(URL) as ws:
        await ws.send(json.dumps({
            "type": "join_match", "player_name": f"TestBot{idx}",
            "client_role": "human", "token": None}, ensure_ascii=False))
        my_word = None
        my_seat = None
        seats = []
        seen = []
        speech_retries = 0
        try:
            async for raw in ws:
                msg = json.loads(raw)
                t = msg.get("type")
                seen.append(t)
                if t == "deal_card":
                    my_word = msg.get("word")
                    assert "identity" not in msg, "human should NOT receive identity"
                elif t == "match_success":
                    my_seat = msg.get("your_seat")
                    seats = msg.get("seats", [])
                elif t == "request_action":
                    if msg.get("action_type") == "speech":
                        # 选一句不含自己词的通用句
                        text = random.choice(GENERIC)
                        if my_word and my_word in text:
                            text = GENERIC[0]
                        await ws.send(json.dumps({"type": "submit_speech", "content": text}, ensure_ascii=False))
                    elif msg.get("action_type") == "vote":
                        cands = [c["seat"] for c in msg.get("candidates", []) if c["seat"] != my_seat]
                        target = random.choice(cands) if cands else None
                        await ws.send(json.dumps({"type": "submit_vote", "target_seat": target}, ensure_ascii=False))
                elif t == "speech_rejected":
                    speech_retries += 1
                    if speech_retries <= 2:
                        await ws.send(json.dumps({"type": "submit_speech", "content": GENERIC[idx % len(GENERIC)]}, ensure_ascii=False))
                elif t == "game_over":
                    results["game_over"] += 1
                    transcript.append(f"client{idx} seat={my_seat} word={my_word} winner={msg.get('winner')}")
                    transcript.append(f"  identities={msg.get('identities')}")
                    transcript.append(f"  seen_types={seen}")
                    return
        except Exception as e:
            results["errors"].append(f"client{idx}: {e!r}")


async def main():
    await asyncio.gather(*(client(i) for i in range(4)))
    print("\n".join(transcript))
    print(f"\n=== game_over received by {results['game_over']}/4 clients ===")
    print(f"errors: {results['errors']}")
    if results["game_over"] == 4 and not results["errors"]:
        print("E2E TEST PASSED [OK]")
    else:
        print("E2E TEST FAILED [FAIL]")

asyncio.run(main())
