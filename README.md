# 系统优化项目二 · PostgreSQL 出租车行程查询性能优化

以真实纽约市黄色出租车行程构造区域与时间窗口查询。用单列时间索引加短连接直连作基线，检验复合 B-tree 索引及 PgBouncer 后端连接复用。另测复合索引加直连长连接，观察客户端可以持续复用连接时的差异。

[研究报告](项目二_出租车行程查询性能优化.md) 说明研究问题、数据处理、实验设计、结果、相关工作和 AI 使用范围。

## 已完成的实测

本机 Apple M2、macOS 26.6.2，PostgreSQL 17.11、PgBouncer 1.26.1、Python 3.12.14。导入 2,952,588 条真实行程，完成 70 轮、26,880 次正式查询，全部成功。逐块校验五种配置的完整结果及行序，完成 21,504 次与基线配对的结果核验。

| 并发 | 配置 | QPS | P95（ms） |
| ---: | --- | ---: | ---: |
| 1 | 基线 | 197.6 | 9.47 |
| 1 | 复合索引 + PgBouncer | 403.1 | 2.52 |
| 12 | 基线 | 588.2 | 42.29 |
| 12 | 复合索引 + PgBouncer | 471.3 | 36.75 |
| 12 | 复合索引 + 直连长连接 | 12,708.3 | 1.72 |

表中为各轮指标中位数。12 并发下，通过 PgBouncer 的每请求短连接增加了客户端建连耗时并降低了吞吐。该结果取自单机回环、预热后的闭环短批次。执行计划和区间估计见报告。

## 同机复测 · 2026-11-30

重新导入同一份数据并重放相同的 70 轮试验，26,880 次请求全部成功。两次请求参数、配置顺序、各轮返回值与行序的摘要逐项一致。复测原始记录存于 `results/recheck-20261130/`。

12 并发复测时，基线为 544.8 QPS、P95 为 50.80 ms。复合索引加客户端长连接达到 13,809.8 QPS、P95 为 1.63 ms。复合索引加 PgBouncer 为 604.4 QPS，其相对基线的吞吐变化方向与首测相反。两次测量均支持能够持续持有连接的客户端复用直连。长连接的首次建连发生在计时前。

## 完整复现

需要非 root 账号、Python 3.12、PostgreSQL 17 的服务端工具（initdb、pg_ctl）和 PgBouncer 1.26.1 或兼容版本。需要预留约 1 GiB 临时磁盘空间，用于原始文件、临时数据库与索引。macOS 使用 Homebrew 时可执行：

~~~sh
brew install postgresql@17 pgbouncer
export PG_BINDIR="$(brew --prefix postgresql@17)/bin"
~~~

Linux 若 pg_config 指向其他版本的客户端库，令 PG_BINDIR 指向 PostgreSQL 17 的服务端 bin 目录。实验在上述 macOS 环境实测，其他系统的性能数值会随版本和硬件变化。

在项目目录运行：

~~~sh
python3.12 -m venv .venv
.venv/bin/pip install -r requirements.txt
.venv/bin/python run.py --out results/reproduced
~~~

课堂演示可以缩短为一轮对照，使用 `.venv/bin/python run.py --blocks 1 --requests 48 --warmup 12 --out results/demo`。此模式用于查看查询计划和校验流程，正式比较使用上面的默认参数。

输出目录须是新目录。run.py 会在本机回环的临时端口启动专用 PostgreSQL 和 PgBouncer，运行结束后停止临时进程并清理临时数据库。它不接入现有实例。首次运行时，若 data/ 内没有源文件，脚本会从 NYC TLC 的官方站点下载并校验固定的 SHA-256。可用 --data 传入存放同一源文件的目录。绝对耗时会随后台负载、软件版本和硬件变化，复现时应同时检查查询结果、执行计划与环境记录。

只核查存档的测量数据时，不必启动数据库：

~~~sh
python3.12 summarize.py results/measured
~~~

## 文件说明

| 文件 | 内容 |
| --- | --- |
| run.py | 下载与校验、PostgreSQL 和 PgBouncer 临时环境、测量入口 |
| dataset.py | 公开数据导入、SQL 和固定种子的请求生成 |
| benchmark.py | 执行计划、正确性检查、预热、多配置对照与逐请求计时 |
| summarize.py | 核对日志并计算分位数、中位数和配对 bootstrap 区间 |
| results/measured/data_manifest.json | 数据来源、固定散列、字段和行数收支 |
| results/measured/environment.json | 主机、版本、数据库与连接池参数、随机种子 |
| results/measured/workload.csv | 每块的查询区域、起点、窗口和热度组 |
| results/measured/requests.csv.gz | 原始逐请求状态、建连/查询/总耗时、输出行数 |
| results/measured/trials.csv | 实际运行顺序、整轮墙钟时间、客户端 CPU、会话增量和结果摘要 |
| results/measured/plans.json | 相同参数下的 PostgreSQL 原始执行计划 |
| results/measured/correctness.json | 结果配对与边界条件检查 |
| results/measured/index_cost.json | 数据表、索引尺寸与建索引耗时样本 |
| results/measured/summary.json | 汇总指标和执行计划摘要 |

随项目保存的 TLC 原始 Parquet 保持原样。便于邮件传输的压缩包包含实验原始记录和数据清单。源 Parquet 约 50 MB，按上面的方式单独取原件。

## AI 使用范围

选题、项目设计、项目实测、分析和撰写由本人完成，代码实现、软件安装、数据导入等由 OpenAI Codex 完成。性能数字来自此机器上 PostgreSQL 和 PgBouncer 的实际运行。复现使用固定公开数据和列出的开源软件，无需调用 AI。
