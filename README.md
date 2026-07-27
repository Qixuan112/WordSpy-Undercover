# 词语卧底 · Word Spy (Undercover)

一个人类 + AI 同场、**顺序发言、逐轮投票**的「谁是卧底 / Word Spy」开源实现。

游戏服务器基于 FastAPI + WebSocket 纯内存实现，AI 玩家作为独立的 [KiraAI](https://github.com/) 插件接入（与人类同协议、同超时、同规则），前端是单文件原生 HTML/JS。整套代码 ~1.7k 行 Python，无外部数据库依赖。

> 🎯 人类玩家看到的只有自己的词，**不被告知自己是卧底还是平民**；AI 玩家在服务端下发了身份用于人格注入（v1 取舍，欢迎讨论对称化方案，见 [CONTRIBUTING.md](CONTRIBUTING.md#路线图v2-候选欢迎讨论认领) 的路线图）。

---

## 玩法速览

4~8 人局，4~6 人配 1 个卧底，7~8 人配 2 个卧底。

- 平民拿到同一个词（如「手风琴」），卧底拿到相近词（如「钢琴」）。
- 每轮按座位顺序发言（10~40 字，包含自己词会被拦截重写）。
- 发言结束全员投票，得票最多者出局，揭示其词与身份。
- 卧底全灭 → 平民胜；卧底数 ≥ 平民数 → 卧底胜。
- 平票本轮无人出局，连续 3 轮平票触发平票者二次投票。

完整规则、轮次、超时、消息协议见 [`server/README.md`](server/README.md)。

---

## 目录结构

```
WordSpy-Undercover/
├── server/                         # 游戏服务器（FastAPI + WS）
│   ├── undercover_server.py        # 主入口：匹配、状态机、编排器、REST/WS
│   ├── speech_controller.py        # 顺序发言轮转 / 动态敏感词 / 超时
│   ├── security.py                 # 限流 / 昵称校验 / 基础防护
│   ├── word_pairs.json             # 词库（20 组近义词对，欢迎扩）
│   ├── bot_client.py               # 4 bot 联调脚本（直连 LLM，不依赖 Kira）
│   ├── e2e_test.py                 # 4 客户端集成测试
│   ├── static/index.html           # 人类玩家前端（单文件）
│   ├── requirements.txt
│   └── README.md                   # 服务器详细运行说明
└── kira_plugin/                    # KiraAI AI 玩家插件
    ├── main.py                     # UndercoverPlugin(BasePlugin)
    ├── ws_client.py                # 游戏服务器 WS 客户端
    ├── prompts.py                  # 结构化 Prompt（平民/卧底人格）
    ├── manifest.json               # KiraAI 插件清单
    └── schema.json                 # 插件配置 schema
```

> 本仓库刻意**只保留自有代码**：上游 `ai_wolf-main`（狼人杀底座）和 `KiraAI-main`（AI 框架）作为外部依赖克隆，未包含在本仓库内。

---

## 快速开始

### 1. 启动游戏服务器

```bash
cd server
python -m venv .venv
# Windows: .venv\Scripts\activate     Linux/Mac: source .venv/bin/activate
pip install -r requirements.txt

# 可调环境变量（都有默认值）
#   TARGET_PLAYERS=4        匹配满员阈值（4~8）
#   SPEECH_TIME_LIMIT=60    发言超时秒（默认偏宽松，适配慢 LLM）
#   VOTE_TIME_LIMIT=50      投票超时秒
#   SPEECH_MIN_CHARS=10 / SPEECH_MAX_CHARS=40

uvicorn undercover_server:app --host 0.0.0.0 --port 18000 --workers 1
```

> ⚠️ `--workers` 必须为 `1`：游戏状态全部在内存中，多 worker 会导致状态不共享。

浏览器打开 `http://localhost:18000/` 进入大厅，输入昵称即可加入匹配。

### 2. 接入 AI 玩家（KiraAI 插件）

> 本仓库的 `kira_plugin/` 是针对 **KiraAI** AI 框架（v2.28+）的插件。KiraAI 是一个支持自定义插件的 LLM agent 框架，需要你自己部署/安装；只要它支持 BasePlugin 生命周期 + `llm_client`/`get_default_fast_llm_client()` 接口就能跑本插件。如果你不用 KiraAI，可以：
>
> - 用 `server/bot_client.py` 直接连任意 OpenAI 兼容 LLM（见下面备注）；
> - 参考 `kira_plugin/ws_client.py` 的 WS 协议实现，移植到 Coze / Dify / LangGraph / 你自己的 agent。

1. 安装并启动 KiraAI 框架，在其 WebUI 配置一个 OpenAI 兼容的 LLM provider（base_url + api_key），将某个模型设为 `default_llm` / `default_fast_llm`（推荐用快速对话模型如 doubao-pro/lite，可把发言延迟降到 2~4s）。
2. 把本仓库 `kira_plugin/` 整个目录拷到 KiraAI 的 `data/plugins/undercover_plugin/` 下。
3. 在 KiraAI WebUI 启用「词语卧底 AI 玩家」插件，填写：
   - `server_url`：`ws://127.0.0.1:18000/ws`
   - `player_name`：AI 昵称（如 `Kira-1`）
   - `llm_timeout`：40（须 < 服务器发言超时）
4. 需要多 AI 混战就启动多个 KiraAI 实例，每个用不同 `player_name`。

### 3. 最小联调闭环（2 人类 + 2 AI）

1. 服务器以 `TARGET_PLAYERS=4` 启动。
2. 启动 2 个 KiraAI 实例，它们会自动 `join_match`。
3. 两个真人浏览器开 `http://<服务器IP>:18000/` 加入。
4. 4 人齐自动开局：发词 → 顺序发言 → 投票 → 结算 → 循环至胜负。

> 没有 KiraAI 也能玩：`python server/bot_client.py` 可以直接连任意 OpenAI 兼容 LLM 跑 4 个 bot 打一局。通过环境变量配置：
>
> ```bash
> # 必填：你自己的 LLM 凭据（默认指向火山方舟 ark-code-latest，改成你的 provider 即可）
> export LLM_API_KEY=sk-xxx
> export LLM_BASE_URL=https://ark.cn-beijing.volces.com/api/coding/v1
> export LLM_MODEL=ark-code-latest
> # 可选：服务器地址 / bot 数量 / 超时
> export SERVER_URL=ws://127.0.0.1:18000/ws
> export BOT_COUNT=4
> python server/bot_client.py
> ```

---

## 已验证

- ✅ Python 全部 `py_compile` 通过
- ✅ 游戏逻辑单测：卧底数分配（4-6 人 1 卧 / 7-8 人 2 卧）、轮转起始座位、平票/全弃权、胜负判定
- ✅ 4 客户端 E2E：匹配→发牌→顺序发言→投票→结算→终局 全链路
- ✅ 真实 LLM 对局（火山方舟 ark-code-latest / doubao）：身份注入、10~40 字发言不漏词、投票解析全工作
- ✅ 慢 LLM 友好的超时架构：服务器 speech 60s / vote 50s / runoff 35s，插件 LLM 40s + 随机降级发言兜底

---

## 社区维护 · 欢迎贡献

这是一个把游戏服务器 + AI 插件独立出来的开源版本，方便社区共同维护，不绑死特定 AI 框架或上游仓库。

**特别欢迎的方向：**

- 📚 **扩词库**：往 `server/word_pairs.json` 加近义词对（当前 20 组，希望到 100+）
- 🎨 **前端改进**：`server/static/index.html` 是单文件原生 JS，想加暗色模式、移动端适配、表情、音效、战绩都在这里
- 🤖 **AI 人格/策略**：`kira_plugin/prompts.py` 的平民/卧底 prompt、投票策略、诈身份行为
- 🔌 **其他 AI 框架适配**：把插件移植到 Coze / Dify / LangGraph / 你自己的 agent 框架，WS 协议在 `server/README.md` §四 有完整定义
- 🧠 **对称化身份**：当前 v1 给 AI 下发了身份、人类不下发。想做「AI 也自己猜身份」的对称公平版，大改 `undercover_server.deal_card` + 插件 prompt 即可
- 🚀 **水平扩展**：把内存状态搬到 Redis，解锁 `--workers > 1` / 多实例
- 🧪 **更多测试**：`e2e_test.py` 现在覆盖 4 人，需要 6/8 人、2 卧、平票 runoff 路径

提 PR / Issue 都欢迎。讨论问题请直接开 issue，较大改动建议先开 issue 讨论方案再动手。

### 运行测试

```bash
cd server
python -m py_compile undercover_server.py speech_controller.py security.py
python e2e_test.py    # 需要服务器在 18000 端口运行
```

---

## License

MIT — 详见 [LICENSE](LICENSE)。基于此项目二次开发、商用、闭源分发都可以，保留版权声明即可。
