//! Memtable 索引 backend 选择器（leaf 模块，无 import）。
//!
//! 本文件存在的原因：`memtable.zig` 仅需一个枚举来选择其有序索引，
//! 但此前为此 import 了 `options.zig`——把整条选项链（`manifest`、
//! `comparer`、`compression`、`events`、`merger`）传递性地拖入每个
//! memtable 消费者。改为依赖一个 2 变体 leaf，可保持存储层与配置层
//! 独立。`options.zig` re-export 此类型，因此 `Options.memtable_backend`
//! 继续可用且不变。
//!
//! # 为什么把枚举单独拎成 leaf 模块
//!
//! 依赖方向是架构问题：memtable 是存储层底层，options 是配置层上层。
//! 如果 memtable 为了一个 2 取值的枚举去 import options，就会把
//! manifest/comparer/compression/events/merger 整条链拉进每个 memtable
//! 消费者，导致编译依赖倒置、循环风险和不必要的重编译。把枚举下沉
//! 到无 import 的 leaf，存储层与配置层解耦；options 再 re-export，
//! 对外 API 不变。
//!
//! # 比喻
//!
//! 像工厂里“只读一个开关标签”的小卡片：卡片本身不引用整本手册，
//! 谁需要手册谁自己去拿。memtable 只需要知道“skiplist 还是 rbtree”，
//! 不需要知道选项链的其它细节。
//!
//! # 明确不做
//!
//! - 不提供运行时选择逻辑：只是枚举值，实际构造由 memtable 层分支。
//! - 不持久化/序列化：memtable backend 是进程内配置，不写入 manifest。
//! - 不新增第三种 backend：保持两种可验证等价的实现，避免分叉。
//!
//! # 不变量
//!
//! - 两种 backend 共享完全相同的契约：编码后的 internal-key 顺序、
//!   拥有所有权的拷贝、快照读。
//! - `skiplist` 是默认；`rbtree` 是更节省空间的替代（无每节点塔指针
//!   数组、无 PRNG 状态）。
//! - 枚举值稳定：`.skiplist`/`.rbtree` 的整数值不参与持久化，但
//!   顺序一旦发布就不再改变。
//!
//! # 布局 (ASCII)
//!
//!    MemtableBackend (2 变体, 无字段)
//!    +-----------+-----------+
//!    | skiplist  | rbtree    |
//!    +-----------+-----------+
//!    skiplist: 跳表, tower 指针数组, xorshift 高度
//!    rbtree:   红黑树, 无 tower, 无 PRNG

const std = @import("std");

/// 哪种有序索引支撑 MemTable。两种 backend 共享完全相同的契约
/// （编码后的 internal-key 顺序、拥有所有权的拷贝、快照读）；
/// skiplist 为默认，rbtree 是更节省空间的替代
/// （无每节点 tower 指针数组、无 PRNG 状态）。
pub const MemtableBackend = enum {
    /// 跳表索引（默认）。
    skiplist,
    /// 红黑树索引（更低的每节点开销）。
    rbtree,
};

test "backends are distinct" {
    try @import("std").testing.expect(.skiplist != MemtableBackend.rbtree);
}
