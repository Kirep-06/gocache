# gocache

[![Go Version](https://img.shields.io/badge/Go-1.24%2B-00ADD8?logo=go&logoColor=white)](https://go.dev/)
[![Production](https://img.shields.io/badge/Production-wall.kirep.top-10B981)](https://wall.kirep.top)

gocache 是一个面向高并发、低 GC 压力场景的 Go 进程内内存缓存库。它使用预分配的零指针环形缓冲区保存键和值，通过 256 个独立加锁的分段支持高并发读写，并提供过期（TTL）、近似 LRU 淘汰、零拷贝缓冲读取（`GetWithBuf`）、批量读取和迭代功能。

## 核心设计

- **256 分段锁**：缓存内部划分为 `[256]segment` 与对应的 `[256]sync.Mutex`，写入与读取通过 `xxhash.Sum64(key)` 低 8 位路由到独立分段，大幅降低多核高并发下的锁竞争。
- **零指针环形缓冲区（RingBuf）**：每个分段预分配一块连续字节切片 `RingBuf`，紧凑写入 `entryHdr`（24 字节定长头）+ `key` + `value`；索引采用每段 256 个有序槽位的扁平 `[]entryPtr` 切片（仅存 `offset`、`hash16`、`keyLen` 数值字段，无 Go 指针）配合二分查找，显著减少 Go 运行时 GC 扫描对象数。
- **近似 LRU 淘汰**：每个分段维护条目访问时间之和（`totalTime`）与条目数（`totalCount`）。当环形缓冲区空间不足触发 `evacuate` 时，按条目过期状态或平均访问时间（`accessTime * totalCount <= totalTime`）淘汰冷数据；仍活跃的热条目被搬迁至环形缓冲区尾部保留（连续搬迁超过 5 次强制淘汰以防止死循环）。

## 性能基准测试

> **测试环境**：`go1.24.8 windows/amd64` · `Intel(R) Core(TM) i7-14650HX`（24 逻辑核）· 65,536 个 Key · 128 B Value · 64 MiB 缓存容量，对比 `gocache` 与 `sync.RWMutex + map[string][]byte`。

| 基准场景 | 实现 | 耗时 (ns/op) | 内存分配 (B/op) | 分配次数 (allocs/op) | 对比 `RWMutex + map` |
|---|---|---:|---:|---:|---|
| **并发写（Set）** | `gocache.Set` | **34.77** | **0** | **0** | **11.0x 吞吐**，零堆分配 |
| **并发写（Set）** | `sync.RWMutex + map` | 383.8 | 148 | 2 | 基线 |
| **并发读（Get）** | `gocache.Get` | **29.44** | 128 | 1 | **2.06x 吞吐** |
| **并发读（复用缓冲）** | `gocache.GetWithBuf` | **27.07** | **0** | **0** | **2.24x 吞吐**，零堆分配 |
| **并发读（Get）** | `sync.RWMutex + map` | 60.73 | 128 | 1 | 基线 |

### 100 万条目 GC 压力对照（独立子进程隔离实测）

> **测试口径**：在独立子进程中各写入 **1,000,000** 条数据（16 B Key + 128 B Value，`gocache` 容量 256 MiB、0 淘汰），稳态后连续触发 5 次 `runtime.GC()` 测量完整 GC 周期与堆对象数。

| 实现 | 条目数 | `HeapObjects`（堆对象数） | `HeapAlloc` | GC Cycle 中位数 | GC Cycle 均值 | 对比结论 |
|---|---:|---:|---:|---:|---:|---|
| **`gocache`** | 1,000,000 | **1,017** | 289.14 MiB | **0.000 ms** | **0.199 ms** | 堆对象减少 **99.95%**，GC 周期均值提速 **~71x** |
| `map[string][]byte` | 1,000,000 | 2,004,647 | 233.79 MiB | 11.743 ms | 14.151 ms | 基线（含 200 万+ 指针对象待扫描） |

### 一键复现

```sh
# 并发读写 Benchmark（Linux / macOS / Git Bash）
go test -run='^$' -bench='.' -benchmem ./...

# 并发读写 Benchmark（Windows PowerShell）
go test -run='^$' -bench='.' -benchmem .

# 100 万条目 GC 对照测试（需跳过 -short）
go test -v -run='^TestGCComparison$' -count=1 .
```

## 生产落地

`gocache` 已作为 UGC 图片社区 **[WallFlow](https://wall.kirep.top)** 的 L1 进程内缓存（64 MiB）在线上生产环境运行，与 L2 Redis 7、L3 MySQL 8 组成三级缓存架构：

- 在 **2 核 2G 阿里云 ECS（7 容器共存 + 5 万壁纸数据）** 真机压测中，单张热点壁纸详情接口经 `gocache` 承接达到 **5,048 QPS（c=100，P50 16.07ms，P99 60.10ms，0 错误率）**，完全隔离 MySQL 读压。

## 安装

需要 Go 1.24 或更新版本。

```sh
go get github.com/Kirep-06/gocache
```

## 使用

```go
package main

import (
	"fmt"

	"github.com/Kirep-06/gocache"
)

func main() {
	cache := gocache.NewCache(100 * 1024 * 1024)
	key := []byte("hello")
	if err := cache.Set(key, []byte("world"), 60); err != nil {
		panic(err)
	}
	value, err := cache.Get(key)
	if err != nil {
		panic(err)
	}
	fmt.Println(string(value))
}
```

`Set` 的第三个参数是过期秒数；小于或等于零表示不过期。创建缓存时会预分配内存，最小容量为 512 KiB。条目即使未过期，也可能在空间不足时被淘汰。

## 示例服务器

`server` 目录包含一个使用 Redis 风格协议的简单 TCP 服务器，支持 `PING`、`DBSIZE`、`GET`、`SET`、`SETEX` 和 `DEL`，并支持连续发送多条命令。

```sh
go run ./server
```

默认监听 `:7788`，性能分析端口为 `localhost:6060`。
