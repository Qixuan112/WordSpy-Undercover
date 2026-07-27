# Contributing

感谢你愿意为词语卧底做贡献！

## 提 issue 之前

- 玩法问题：先看 [`server/README.md`](server/README.md) 第五节「关键设计要点」和第六节「已知 v1 简化项」，部分现象是有意设计。
- Bug 报告：请附 ① 启动命令和环境变量 ② 玩家人数 / 卧底数 ③ 复现步骤 ④ 服务器控制台日志。

## 提 PR 流程

1. Fork + 新分支（`feature/xxx` / `fix/xxx`）。
2. 改完后在 `server/` 下跑 `python -m py_compile *.py` 确保无语法错误，能跑通 `python e2e_test.py` 更佳。
3. PR 描述里写清动机、改动、测试方式。大改建议先开 issue 对齐方案。

## 代码风格

- Python 遵循 PEP 8，行宽 100。注释只写「代码表达不了的约束」，不写「下一行做了什么」。
- 前端是单文件 `index.html`，保持原生 JS（不引入构建工具），需要加库时请先在 issue 讨论。

## 路线图（v2 候选，欢迎讨论/认领）

- [ ] 身份对称化：人类/AI 都不直接告知身份，靠推理判断
- [ ] Redis 状态层 → 多 worker 水平扩展
- [ ] 房间系统（多局并行 + 邀请码）
- [ ] 词库扩到 100+，分词类/难度
- [ ] 适配其他 AI 框架（Coze/Dify/LangGraph 官方 adapter）
- [ ] 战绩持久化与排行榜
- [ ] 移动端 UI 适配 / 暗色模式
- [ ] 观众/观战模式
