# 审计修静默失败：OOM 吞错、聚合丢失、自有命名空间松解析

> 对应提交 `84b5cb4`。一句话：全库扫出 4 处“出错但不说”的洞，全部改 loud，
> 另有 2 处“看起来像洞、实则是正确 fail-open”经核验保留。

## 1. 为什么做

静默失败是数据库里最贵的 bug：错了还说自己对了。本轮按三类模式全库 grep
（`catch {}/catch 0/或orelse-return-default`、`void` 函数里的 fallible 调用、
`orelse continue` 跳过），逐处判定是“正确 fail-open”还是“真洞”，真洞修，
误报留注释。

## 2. 方案是怎么选出来的（每处都是二选一）

- **`collectAggs`（sql）**：`void` + `out.append catch {}`。OOM 时聚合节点被
  静默丢弃 → GROUP BY 算出错误结果。修法是改 `!void` + `try`（调用方本就
  fallible，两处加 `try` 即可）。备选“保持 void、调用方检查长度”被毙：长度
  对不上时已无法定位丢了谁，不如直接传播错误。
- **WAL replay 与 keyspan 加载（db）**：`put/add/rangeKey* catch {}`。复盘时
  OOM 会静默丢写入/墓碑 → 删过的数据复活。修法是 `try`（`open`/`loadKeyspans`
  本就返回错误，周围几行全是 `try`，风格一致）。备选“保持吞错保启动”被毙：
  打不开的库比“打开但读出错误数据”的库诚实一万倍；corruption 容忍
  （`Batch.decode catch continue`）与 OOM 传播是两回事，前者保留。
- **`Protocol.parse`**：同 `merger_name` 一类的字符串选择器，未知名字静默回
  raft。沿用既定双层方案：`parse` 保持兼容，新增严格 `tryParse` + 单测。
- **`parseLogIndex orelse`**（persist 三处）：自有 `log/` 命名空间下不可能有
  外来 key，解析失败只可能是 corruption/版本错位。`continue` 跳过会造成日志
  空洞或读偏（删错区间、lastIndex 归零），改 `error.Corruption` + 注入脏 key
  的回归单测。
- **保留（核验为正确）**：`fileRelevantForIter` 解码失败返回 true——过滤器
  fail-open 方向必须是“多读”（误杀文件会丢数据）；`block_cache.insert
  catch {}`——缓存本就 best-effort；`close()` 里的三个 `catch {}`——想修得把
  `close` 改 fallible，100+ 调用点全动，收益/风险比不划算，明确记为已知局限。

## 3. 关键机制

无新机制，全是错误传播方向修正 + 注释写明“为什么这里 loud/为什么那里吞”。
位置：`src/sql/sql_exec.zig:collectAggs`、`src/kv/db.zig`（open replay、
`loadKeyspans`）、`src/replication/repl_core.zig:tryParse`、
`src/raft/raft_persist.zig`（delete/load/last 三函数）。

## 4. 过程中抓到的 bug（含自己挖的坑，如实记录）

- **真·审计战果**：4 类全部命中，无一误报（见上）。
- **自己挖的坑 x2**：把 `rangeKeyDelete` 在两处 replay 路径里照抄成 4 参数
  （kind==3 的 delete 根本没有 suffix 参数），`zig build check` 两次拦下。
  教训：跨行复制签名时必须对着声明看，`catch {}` 改 `try` 时尤其容易顺手
  “补”参数——diff 里凡是参数列表有变化的行都要逐字核对。最终 diff 已确认为
  纯 `catch {}`→`try`，零参数变化（`git diff | grep rangeKeyDelete` 验证）。

## 5. 验证矩阵

- `zig build check`：通过（含上述两次真实拦截）。
- `zig build test`：全通过（新增 tryParse 单测、脏 log-key 单测）。
- `zig fmt --check`：干净。

## 6. 诚实声明

- `DB.close()` 的落盘错误吞没是已知未修项（签名改动太大，另议；备选是加
  `closeWithError` 双 API，但双 API 本身也是维护负担）。
- OOM 路径的 `try` 化无法被常规单测覆盖（测不了真实 OOM），正确性靠“与周围
  `try` 一致 + 代码审查”保证，手记里写清楚，不假装测过。
