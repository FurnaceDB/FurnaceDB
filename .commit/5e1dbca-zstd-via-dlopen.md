# zstd：把压缩库当外卖点，不配中央厨房

> 提交：`5e1dbca` —— `src/zstd.zig` 新增，`compression` 门面接通，SST tag 2
> 生效，构建产物显式链 libc。
> 对应需求：P1 功能缺口之 Zstd（此前是显式 stub）。

## 为什么做

压缩四格里空了一格：`none` 裸奔、`snappy`/`lz4` 自研、`zstd` 永远报
`UnsupportedCompression`。冷数据场景（备份、归档、读得少写得少）正是
zstd 的主场——压得最狠，解压只慢一点。Pebble 上游用 Go 版 klauspost
vendor，我们是 Zig，只能另找出路。

## 方案是怎么选出来的

摆在桌上有四条路，毙了三条：

1. **纯 Zig 重写 zstd（毙）**——zstd 解码器 = Huffman + FSE + LZ77 + 帧格式，
   光 FSE 状态机就能吃掉一周，还必然藏 bug。编解码器是“买比造对”的典型。
2. **构建期 link 系统库（毙）**——本机只有运行时 `.so.1`，没有开发头和
   `.so` 软链；CI 倒是能 `apt-get`，但本地验不了就等于没验。违反“本地能
   验”铁律。
3. **把 C 源码 vendor 进仓库（毙）**——cargo 缓存里倒是有全套 zstd 1.5.7
   源码，但上 MB 的 C 代码进纯 Zig 仓库，review 成本和归属感全崩。
4. **运行时 `dlopen`（采用）**——零构建依赖、零头文件：五个稳定 ABI 函数
   （`compressBound/compress/decompress/isError`，1.0 起不变）手写签名直调；
   库不在就报原来的 `UnsupportedCompression`，行为和 stub 时代一字不差。

## 关键机制

- **帧格式是自家的**：`varint(未压缩长) ++ 原生 zstd 帧`，和 LZ4 同一招。
  解码先读长、按长分配，长度对不上/截断一律 `Corruption`。
- **进程级单例**：`std.atomic.Mutex` 自旋守卫的一次性解析（初始化几微秒，
  自旋足够）。这里有个版本坑：0.16/0.17 的 `Mutex` 躲在不同模块
  （`std.Io` vs `std.atomic`），两者共有的只有 `std.atomic.Mutex`——选它是
  双工具链兼容的唯一解。
- **SST 侧零摩擦**：block trailer 的 tag 2 早就给 zstd 预留了，
  `verifyBlock` 只需把白名单加一个数；`fromU8` 的 fail-open 语义不变，
  无库机器读 zstd 表依然大声报错，绝不吐静默垃圾。

## 过程中抓到的三个 bug

1. **裸 soname 打不开（环境）**：`dlopen("libzstd.so.1")` 报 FileNotFound，
   绝对路径却能开——沙箱没给 loader 缓存面子。修法：候选路径表
   （Debian 双架构绝对路径打底，soname 垫底），按序试。
2. **`std.DynLib` 的 ELF 自加载后端会 segfault（根因级）**：没链 libc 的
   二进制走纯 Zig ELF loader，它调 `ZSTD_compress` 直接崩（直连验证库本身
   没问题，`n=32` 一次成功）。修法两层：`builtin.link_libc` 编译期门
   （无 libc 的二进制连试都不试，报不支持），`build.zig` 给四个产物
   （库/exe/两份测试）全部 `mod.link_libc = true`。裸 `zig test`（无 libc）
   走 SKIP 分支，安全不崩。
3. **恶意长度 preamble 招来 OOM-killer（脏水电池立功）**：变异输入的
   varint 宣称数 GB，`alloc` 直接把测试进程送进 OOM-killer（SIGKILL，连
   报错机会都不给）。修法：和 snappy/lz4 对齐的 1GB 封顶，超了即
   `Corruption`。教训：凡是“按输入声明分配”的地方，封顶是标配，
   不是优化。

## 验证矩阵

- `src/zstd.zig` 真跑（roundtrip + 空输入 + 半截帧）：0.16/0.17-dev 双过
  （`zig test src/zstd.zig -lc`，`-lc` 是关键——否则走 SKIP）。
- 门面/SST/hostile 全套：`compression` roundtrip、`TableReader` zstd 表、
  脏水三编解码混合变异 300 轮。
- 全量：`fmt`、`build test`、`build` 双工具链绿；ReleaseSafe 在总矩阵里覆盖。
- 负路径：无库/静态二进制 → `available()` 为假 → `UnsupportedCompression`，
  由 `isSupported()` 自洽断言锁死（门面与探针必须一致）。

## 诚实声明

- 非 Linux：`isSupportedTarget()` 直接关（macOS 的 dylib、Windows 的 dll
  路径没人验过，不卖没测过的保证）。
- 压缩级别写死 3：调参旋钮以后再说，先保证对。
- CI 的 ubuntu 自带 `libzstd.so.1`，无需 `apt`；换发行版若缺库，测试自动
  SKIP 而不是红——矩阵里记得看 skip 数，别把“没测”当“测过”。
