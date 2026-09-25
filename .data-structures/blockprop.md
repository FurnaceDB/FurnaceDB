# 块属性与比较器：门卫名单与字典序

> 一句话：它是“整栋楼没我要找的人就不进楼”的门卫名单（TableProperties/PrefixFilter）+ “按什么序排书架”的字典（Comparer），像快递按小区名单跳过整栋楼、按拼音找书，源码在 `src/kv/blockprop.zig`（`TableProperties/Collector/Filter/PrefixFilter`）+ `src/kv/comparer.zig`（`Comparer/default_comparer/fixed4_comparer/resolve`），Pebble `block-property/comparer` 镜像。（行号漂移，以符号名为准）

## 1 生活比喻

小区有 100 栋楼，每栋门口贴“本栋住户姓啥区间”（`smallest_user~largest_user`）。找 `app/7` 时门卫只放行区间能含 `app/` 的楼（`PrefixFilter.intersects`），其余整栋跳过。书架排序另有一本字典：默认按字节序（`BytewiseComparator`），测试架按前 4 字节分格（`Fixed4Prefix`）。字典错了，全馆检索全错——所以 `Options.comparer()` 是唯一入口，名字对不上要么 fail-open 默认，要么 `validate` 大声拦。

## 2 为什么需要它

没有块属性，每个查询都要开每栋楼（每表）翻一遍，I/O 放大；没有可插拔比较器，前缀提取/分隔符优化无处挂。对应源码：`blockprop.zig` 头注明“建表收集、读时整表跳过”；`comparer.zig` 头注明“Pebble comparer.go 镜像”。

## 3 长什么样

```
TableProperties{ num_entries, data_bytes, smallest_user?, largest_user? }
Collector{ add(key,val), finish(blob) }   // 建表时观察
Filter{ intersects(props)->bool }         // 读时整表投票
PrefixFilter{ prefix } -> Filter          // [lo,hi] 与前缀区间重叠即放行
Comparer{ name, compare, split, prefix, separator?, successor? }
```

| 判断 | 规则 | 代价 |
|---|---|---|
| 无界表（缺界） | fail-open 放行 | O(1) |
| `hi < prefix` | 整表跳过 | O(1) |
| `lo/hi` 任一以 prefix 开头 | 放行 | O(prefix) |
| `lo < prefix <= hi`（跨档） | 放行（可能含） | O(prefix) |
| 比较器未知名 | `resolve` 回默认；`validate`  loud | O(1) |

不变量：过滤器只可“误放”（fail-open），不可“误杀”（fail-closed）；比较器全库唯一（`Options.comparer()`）。

## 4 源码实现

- `src/kv/blockprop.zig: TableProperties/PrefixFilter.filter/intersects`：`smallest/largest` 缺界即 `true`；重叠判三段（hi 门 + 前缀命中 + 跨档放行），单测 `prefix filter intersects` 钉死。
- `src/kv/comparer.zig: Comparer.equal/less/default_comparer/fixed4_comparer`：字节序默认 + 4 字节前缀示例；`resolve` fail-open 默认，`tryResolve` 严格 null，`Options.validate` 拦拼写错。
- `src/kv/options.zig: Options.comparer()`：唯一解析入口，杜绝各模块各调各的。
- `src/kv/sstable.zig` 建表侧：`TableProperties` 随构建收集（`num_entries/data_bytes/最小最大`），读侧 `Filter` 整表投票。
- 以符号名为准：搜 `PrefixFilter`、`default_comparer`、`Options.comparer` 即到。

## 5 在本仓库的演进

- `870ba01` 性能批：Bloom/缓存/剪枝一次收敛，块属性即“整表剪枝”一角。
- `e4c6e03` 删除/GC 批：`Collector/Filter` 接口定型（Pebble 式 vtable，无全局量）。
- `014ab8d` 可插拔 merger 同构：comparer/merger 同为函数指针结构，`resolve` fail-open + `validate` loud 同策略。
- 以 git 为准：`git show 870ba01 --stat` 看剪枝全家桶。

## 6 动手玩

实验 1——前缀跳过：`props={zzz,zzz/9}` 查 `app/` 得 `false`；`props={}`（无界）得 `true`（fail-open）。

实验 2——比较器切换：`fixed4_comparer.prefix("abcdefgh")=="abcd"`，`split` 短键钳位。

实验 3——拼写错：`resolve("typo")` 回默认，`tryResolve("typo")==null` + `Options.validate` 报错，对比两种策略。

## 7 自测3问

1. 过滤器为什么只许误放不许误杀？
   <details><summary>答案</summary>误放最多多读一表（慢），误杀是丢数据（错）。缺界/不确定一律放行，正确优先。</details>

2. 比较器为什么全库唯一入口？
   <details><summary>答案</summary>序是全局契约：SST/内存表/迭代器/事务冲突全依赖同一序，分叉即全错。`Options.comparer()` 卡死单源。</details>

3. `resolve` 与 `tryResolve` 何时各用？
   <details><summary>答案</summary>读旧数据 fail-open（`resolve` 回默认能开库）；建库/改配置 loud（`tryResolve`+`validate` 拦拼写错）。</details>

## 8 误区与扩展

- 误区 1：“前缀过滤=布隆”→ 纠正：布隆是块级概率结构（有假阳性无假阴性），前缀过滤是表级确定区间判断，两层叠加。
- 误区 2：“比较器只是排序”→ 纠正：它还管前缀抽取/分隔符/后继（SST 索引瘦身全靠它）。
- 误区 3：“未知名该直接报错”→ 纠正：读路径 fail-open 保可开库，写/配置路径 loud 保不进脏配置，分场景。
- 下一步：读 `.data-structures/sstable.md`（建表收集）→ `.data-structures/bloom-filter.md`（块级剪枝）→ `.algorithms/ondemand-read.md`（读时投票）→ Pebble comparer/block-property 文档对照。
