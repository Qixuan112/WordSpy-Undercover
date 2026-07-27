# 《词语卧底》顺序打字对战版 · 运行说明

本目录为**游戏服务器**（基于 ai_wolf 架构改造），AI 玩家由独立的 KiraAI 插件接入（见仓库根目录 `kira_plugin/`）。

## 目录结构

```
WordSpy-Undercover/
├── server/                            # ★ 游戏服务器（本目录）
│   ├── undercover_server.py           # FastAPI + WS 业务主通道 + 匹配 + 游戏状态机 + 编排器
│   ├── speech_controller.py           # 顺序发言控制器（轮转/敏感词/超时）
│   ├── security.py                    # 限流 / 昵称校验 / 基础防护
│   ├── word_pairs.json                # 词库（20 组近义词对）
│   ├── bot_client.py                  # 独立 LLM 多实例测试脚本（不依赖 KiraAI）
│   ├── e2e_test.py                    # 4 客户端集成测试
│   ├── requirements.txt
│   ├── static/index.html              # 人类前端（单文件原生 JS）
│   └── README.md
└── kira_plugin/                       # ★ AI 玩家 KiraAI 插件
    ├── manifest.json
    ├── schema.json
    ├── main.py                        # UndercoverPlugin(BasePlugin)
    ├── ws_client.py                   # 游戏服务器 WS 客户端
    └── prompts.py                     # 结构化 Prompt（人格注入）
```

## 一、启动游戏服务器

```bash
cd Word_Spy/server
python -m venv .venv
# Windows: .venv\Scripts\activate   | Linux: source .venv/bin/activate
pip install -r requirements.txt

# （可选）环境变量调参，默认即可跑
#   TARGET_PLAYERS=4        匹配满员阈值（4~8，2人类+2AI 测试用 4）
#   SPEECH_TIME_LIMIT=60    发言超时秒
#   VOTE_TIME_LIMIT=50      投票超时秒
#   SPEECH_MIN_CHARS=10 / SPEECH_MAX_CHARS=40

uvicorn undercover_server:app --host 0.0.0.0 --port 18000 --workers 1
```

> ⚠️ `--workers` 必须为 1：游戏状态在内存中，多 worker 会导致状态不共享、WS 连接错位。
> 浏览器打开 `http://localhost:18000/` 即进入大厅。

## 二、配置并启动 AI 玩家（KiraAI 插件）

1. **先在 KiraAI WebUI 配好 LLM**：提供商页配一个 OpenAI 兼容 provider（base_url + api_key），
   模型页把某个 LLM 设为 `default_llm` / `default_fast_llm`。否则插件 LLM 调用会抛错走降级。

2. **插件配置**：WebUI 插件页找到"词语卧底 AI 玩家"，填：
   - `server_url`：`ws://127.0.0.1:18000/ws`（指向游戏服务器）
   - `player_name`：AI 昵称（如 Kira-1）
   - `llm_timeout`：40（须 < 发言 60s / 投票 50s；框架/推理模型较慢，默认 40s 留余量）
   - 其余可用默认（平民/卧底人格提示词已内置）

3. **多 AI 实例**：启动多个 KiraAI 实例（可用不同配置/工作目录），每个实例加载本插件并填不同
   `player_name`，即可模拟多 AI 混战。例如：

   ```bash
   # 实例 1（配置文件 A，player_name=Kira-1）
   python main.py --config config_a.yaml
   # 实例 2（配置文件 B，player_name=Kira-2）
   python main.py --config config_b.yaml
   ```

   每个实例作为一个独立 WS 客户端连入游戏服务器，与人类同协议、同规则、同超时。

## 三、联调最小闭环（2 人类 + 2 AI）

1. 启动游戏服务器（`TARGET_PLAYERS=4`）。
2. 启动 2 个 KiraAI 实例（player_name=Kira-1 / Kira-2），它们自动 `join_match` 入队。
3. 两个真人浏览器开 `http://<服务器IP>:18000/`，输入昵称加入。
4. 4 人齐后服务器自动 `game_start` -> 发词卡 -> 顺序发言 -> 投票 -> 结算，循环至胜负。

**观察点**：
- 词卡只显示自己的词（不出现"你是卧底/平民"字样）。
- 他人发言时输入框置灰 + 倒计时环；轮到自己时输入框激活 + 实时字数 10~40。
- 发言含自己的词会被拦截提示重写。
- 投票点击即锁定不可改。
- 终局弹窗揭示全员身份与词。

## 四、消息协议（WS，`/ws`）

完整 19 类消息见方案文档 §3.4.3。核心流：
`join_match → match_queued → match_success → game_start → deal_card → round_start
 → request_action(speech)/turn_change → submit_speech → speech_broadcast
 → phase_change(vote) → request_action(vote) → submit_vote → vote_ack
 → vote_result → round_result/下一轮 → game_over`

身份隔离：`deal_card` 仅下发本人 `word`（AI 座位额外下发 `identity` 供人格注入，人类不下发）；
`vote_result` 仅揭示被淘汰者的词与身份；`game_over` 才全量下发 `words`/`identities`。

## 五、关键设计要点

- **顺序发言**：按座位号顺序，每轮起始座位 `((round-1) mod N)+1` 轮转，保证公平。
- **动态敏感词**：发言包含玩家自己的词 -> `WORD_REVEALED` 拦截重写（不查全局黑名单）。
- **平票兜底**：平票本轮无人出局；连续 3 轮平票触发仅平票者二次投票；二次投票仍平票则计数清零进下一轮。
- **卧底数**：4~6 人 1 卧，7~8 人 2 卧。
- **超时弃权**：发言 60s / 投票 50s / 二次投票 35s，AI 与人类同罚（AI 内部 LLM 阈值 40s + 随机降级兜底）。默认值偏宽松以适配框架/推理模型的"思考"延迟，可用环境变量调小。
- **胜负**：卧底全灭 -> 平民胜；卧底数 ≥ 平民数 -> 卧底胜。

## 六、已知 v1 简化项

- 重连后若正轮到自己发言，服务器不重发 `request_action`；前端依 `state_sync.current_seat` 自行恢复输入态。
- 水平扩展（多 worker）需引入 Redis pubsub + 共享状态层，本期未实现。
- 词库当前 20 组，可扩充至 30+。
