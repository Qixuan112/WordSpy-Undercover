"""prompts.py -- 词语卧底 AI 玩家的结构化 Prompt 构造

身份/词语仅取自插件私有状态（deal_card 下发），不包含任何他人词或完整词对，
确保 AI 与人类信息边界一致（V8.1 §3.3.7）。
"""


def _format_history(history: list[dict]) -> str:
    if not history:
        return ""
    lines = []
    for h in history:
        status = h.get("status", "OK")
        if status == "TIMEOUT":
            content = "（超时未发言）"
        else:
            content = h.get("content", "")
        round_num = h.get("round", "?")
        seat_num = h.get("seat", "?")
        lines.append(f"第{round_num}轮 {seat_num}号: {content}")
    return "\n".join(lines)


def _alive_text(seats: list[dict]) -> str:
    alive = [s for s in seats if s.get("alive")]
    return "，".join(
        f"{s['seat']}号{s['name']}({'AI' if s.get('is_ai') else '人'})" for s in alive)


def build_speech_prompt(persona: str, identity: str | None, my_word: str | None,
                        my_seat: int | None, seats: list[dict],
                        history: list[dict], round_num: int,
                        min_chars: int, max_chars: int,
                        avoid_strict: bool = False) -> str:
    if identity == "UNDERCOVER":
        identity_label = "卧底（你的词和其他人不同）"
        tactic = "你是卧底：你的词与多数人不同，要模仿平民语气给出模糊但合理的描述，不要暴露你与别人的词不同。"
    elif identity == "CIVILIAN":
        identity_label = "平民"
        tactic = "你是平民：用生活化口吻描述你的词，便于同类平民相认。"
    else:
        identity_label = "未知（你还不确定自己是否卧底，请描述自己的词）"
        tactic = "描述你的词，若你怀疑自己词与他人不同，描述可适当模糊。"

    avoid_extra = ""
    if avoid_strict:
        avoid_extra = ("\n【重要】你上一次发言包含了自己的词语，被系统拦截。"
                       "这次务必换一种完全不涉及该词任何字的说法。")

    return (
        f"你正在玩\"词语卧底\"游戏。规则：每人按座位号顺序发言一句描述自己的词，"
        f"不能直接说出词，{min_chars}~{max_chars}字。发言后大家投票淘汰怀疑的卧底。\n\n"
        f"【你的身份】{identity_label}\n"
        f"【你的词语】{my_word}\n"
        f"【你的座位】{my_seat}号\n"
        f"【当前轮次】第{round_num}轮\n"
        f"【存活玩家】{_alive_text(seats)}\n\n"
        f"【历史发言】\n{_format_history(history) or '（你是第一个发言）'}\n\n"
        f"【人格/策略】\n{persona}\n\n"
        f"【要求】\n"
        f"1. 描述你的词语，但绝不能直接说出\"{my_word}\"这几个字，也不要用其中单字凑成该词。{avoid_extra}\n"
        f"2. 控制在{min_chars}~{max_chars}个字以内，只输出发言内容本身，不要输出解释、前缀、引号或多余字符。\n"
        f"3. {tactic}\n"
        f"现在直接输出你的发言（仅发言内容）："
    )


def build_vote_prompt(identity: str | None, my_word: str | None, my_seat: int | None,
                      seats: list[dict], history: list[dict],
                      cand_seats: list[int], cand_names: dict, round_num: int) -> str:
    if identity == "UNDERCOVER":
        tactic = "你是卧底：尽量把票投向平民，保护自己，避免投向同伙。"
    elif identity == "CIVILIAN":
        tactic = "你是平民：投出你认为的卧底。"
    else:
        tactic = "投出你认为最可疑的人。"

    cand_text = "，".join(f"{s}号{cand_names.get(s, '?')}" for s in cand_seats)
    return (
        f"你正在玩\"词语卧底\"游戏，现在进入投票阶段，要投出你怀疑的卧底。\n\n"
        f"【你的身份】{'卧底' if identity == 'UNDERCOVER' else ('平民' if identity == 'CIVILIAN' else '未知')}\n"
        f"【你的词语】{my_word}\n"
        f"【你的座位】{my_seat}号\n"
        f"【当前轮次】第{round_num}轮\n"
        f"【历史发言】\n{_format_history(history) or '（无）'}\n\n"
        f"【候选人（只能投其中一人，不能投自己）】\n{cand_text}\n\n"
        f"【要求】\n"
        f"1. 根据发言推理谁最可能是卧底（词和别人不同、描述异常、刻意模糊的人）。\n"
        f"2. {tactic}\n"
        f"3. 只输出你要投的候选人的座位号数字（如 3），不要输出任何其他文字。\n\n"
        f"你要投的座位号是："
    )
