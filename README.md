markdown
# RaftCache

RaftCache 是一个基于 Raft 共识算法的强一致性分布式内存缓存系统。它结合了多策略本地缓存（LRU / LFU / ARC）与 Raft 协议，提供高可用、线性一致性的键值存储服务。

## 特性

- Raft 完整实现：Leader 选举、日志复制、安全性保证、成员变更（可扩展）。
- 多策略缓存：支持 LRU、LFU、ARC 三种淘汰算法，可按需选择。
- 持久化与恢复：WAL（预写日志）保证崩溃可恢复，快照机制防止日志无限增长。
- 网络层：基于 gRPC 的节点通信与客户端转发，支持超时控制。
- 过期防雪崩：支持 TTL，并内置随机抖动（Jitter），避免大量 key 同时失效。
- 布隆过滤器：快速拦截不存在的 key，减轻后端压力。
- 线性一致性读：Leader 通过心跳确认身份，Follower 通过 ReadIndex 机制实现强一致读。

## 架构概览

- RaftNode：核心共识模块，包含选举、日志复制、状态机应用。
- RaftWAL：管理日志和快照的持久化。
- GRpcServer / RaftRpcProvider：网络层抽象与 gRPC 实现。
- SafeCache：分片缓存 + 布隆过滤器 + 互斥锁防击穿。
- ICachePolicy：统一缓存接口，LRUCache / LFUCache / ARCCache 具体实现。

## 环境依赖

- C++17 编译器（GCC 7+，Clang 6+，MSVC 2019+）
- CMake 3.10+
- gRPC 1.50+ 与 Protobuf

Ubuntu 20.04/22.04 安装依赖示例：
```bash
sudo apt update
sudo apt install -y cmake build-essential
sudo apt install -y libgrpc++-dev protobuf-compiler-grpc
编译
bash
git clone https://github.com/ckl1ng/RaftCache.git
cd RaftCache
mkdir build && cd build
cmake ..
make -j$(nproc)
生成的可执行文件为 CacheBenchmark。

运行集群
默认启动 3 个节点，地址分别为：

节点 0：127.0.0.1:50000

节点 1：127.0.0.1:50001

节点 2：127.0.0.1:50002

打开三个终端，分别执行：

bash
./CacheBenchmark 0   # 终端1
./CacheBenchmark 1   # 终端2
./CacheBenchmark 2   # 终端3
启动后会自动进行选举，其中一个节点成为 Leader。

客户端命令
在任意节点的交互界面输入数字选择操作：

选项	说明
1	GET：线性一致性读，输入 key 返回 value
2	PUT：写入键值对，输入 key 和 value
3	DEL：删除键，输入 key
4	Status：查看节点角色、任期等状态
写操作（PUT/DEL）：

若当前节点是 Leader，直接提交到 Raft 日志；

若是 Follower，自动转发给 Leader。

读操作（GET）：

Leader 节点通过心跳确认自己仍是合法 Leader，然后从本地缓存读取。

Follower 节点向 Leader 请求 ReadIndex，等待本地状态机追上后读取。

缓存策略配置
SafeCache 将 key 哈希到多个分片，减少锁竞争。

创建示例：

cpp
auto cache = std::make_shared<SafeCache<std::string, std::string>>(32, 100, CacheAlgo::LRU);
支持的算法：CacheAlgo::LRU，CacheAlgo::LFU，CacheAlgo::ARC。

过期时间与抖动：

cpp
cache->put("key", "value", 60000);  // 实际过期时间增加 ±10% 随机偏移
布隆过滤器在 SafeCache::get(key, db_loader, ttl) 中自动使用，防止缓存穿透。

持久化文件
节点运行时会生成以下文件（以节点 0 为例）：

raft_meta_0.bin：当前 term 和 votedFor

raft_log_0.wal：日志条目（term / index / command）

raft_snapshot_0.bin：快照（lastIncludedIndex, lastIncludedTerm, 序列化缓存数据）

测试验证
选举与故障转移：杀死 Leader 节点，剩余节点会重新选举。

线性一致性读：写入后立即从 Follower 读取，应能读到最新值。

网络分区：Follower 读请求会因无法联系 Leader 而失败，符合线性一致性要求。