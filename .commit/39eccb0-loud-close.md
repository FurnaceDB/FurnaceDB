# loud 关闭：closeWithError/syncAll 与两次 UAF 教训

> 对应分支 `feat/vector` 提交 `39eccb0`。一句话：关库落盘失败从“吞掉”
> 变成 loud，顺手被自己的测试上了一课：消费型句柄碰一下就 UAF。

## 1. 为什么做

`DB.close()` 里 `syncWal/persistManifest/persistKeyspans` 全 `catch {}`：
磁盘满、目录被删、权限丢失时关库显示成功，数据其实没落盘。这是 durability
级别的谎言，优先级高于一切性能工作。

## 2. 方案是怎么选出来的

- **备选 A：close 直接变 fallible**——100+ 调用点（含 `defer`）全得改，
  `defer` 里还传不出错。毙掉：blast radius 失控。
- **备选 B（采用）：双 API**——`closeWithError`（fallible，消费句柄）+
  `syncAll`（fallible 落盘但不关）+ `close` 保持原语义并文档化其 best-effort
  范围。CLI 模式：`defer db.close()` 留作安全网 + 成功路径尾加
  `try db.syncAll()`（网住了早退，loud 盖住成功路）。
- errdefer 保证 persist 失败仍释放一切（错的是数据，不是泄漏）。

## 3. 关键机制

`src/kv/db.zig: close/closeWithError/syncAll/freeResources`；
CLI 12 个 verb 尾全加 `try db.syncAll()`；只读 helper 不动（无 dirty 即 no-op）；
`?*DB` 开关模式写进测试当范例（消费后置空，defer 跳过）。

## 4. 过程中抓到的 bug（本轮最佳教材）

- **UAF #1（我的 CLI 写法）**：`try db.closeWithError()` + `defer db.close()`——
  前者已销毁 `self`，后者再读 `self.closed` 即野指针。check 不拦（类型全对），
  是测试的 segfault 拦下的。修：成功路只调 `syncAll`，消费型调用永不配 defer。
- **UAF #2（我的测试）**：失败块 `defer db.close()` 在消费后照跑——同上。
  修：`?*DB` 开关。
- **测试逻辑洞**：失败块只做了 `get`（无 dirty），persist 被跳过、`closeWithError`
  “成功”——测了个寂寞，还顺带触发 UAF #2。修：先 `set` 弄脏再删目录。
- 三个坑环环相扣，结论写进文档注释：**消费后碰句柄即未定义，开关模式是唯一正解**。

## 5. 验证矩阵

- `check` / `test` / `fmt` 全过；失败路径（删目录）+ 成功路径（重开可见）+
  只读路径 + `syncAll` 双调幂等，全有单测。

## 6. 诚实声明

- `close()` 本身还是吞错——签名所限，只能文档化 + 新代码一律走 syncAll。
- 删目录触发的错误种类是平台相关的，测试只断言“出错”（any），不断言具体值。
