#ifndef SKELETON_HPP
#define SKELETON_HPP

#include "Common.hpp"
#include "RaftRpcProvider.hpp"
#include "ExpirationGenerator.hpp"
#include "RaftWAL.hpp"
#include <iostream>
#include <vector>
#include <string>
#include <mutex>
#include <thread>
#include <functional>
#include <condition_variable>
#include <memory>

// ==========================================
// 3. Raft 节点核心实现
// ==========================================
class RaftNode {
private:
    std::mutex mtx_;
    NodeState state_;
    int me_;                        // 我的节点 ID
    
    // === 持久化状态 ===
    int current_term_;
    int current_leader_id_ = -1;
    int voted_for_;
    std::vector<LogEntry> logs_;

    // === 易失状态 ===
    int commit_index_;
    int last_applied_;

    // === Leader 专属易失状态 ===
    std::vector<int> next_index_;
    std::vector<int> match_index_;

    int peers_size_;                // 集群总节点数
    RaftRpcProvider* rpc_;          // 注入的网络层指针
    RaftWAL wal_;

    std::condition_variable apply_cond_;
    std::condition_variable read_cond_;

    ExpirationGenerator jitter_generator_; // 过期时间(随机数生成器)
    std::chrono::system_clock::time_point last_heartbeat_time_; // 上次收到心跳的时间
    
    int last_included_index_ = 0; // 已经包含在快照中的最后一个日志索引
    int last_included_term_ = 0;  // 已经包含在快照中的最后一个日志的任期

    // 缓存失效的回调函数
    std::function<void(std::string, std::string, std::string)> apply_callback_;

    std::function<std::string()>save_snapshot_callback_;

    std::function<void(std::string)> load_snapshot_callback_;

    std::function<std::pair<bool, std::string>(std::string)> read_callback_;

    int GetArrayIndex(int log_index) {
        return log_index - last_included_index_;
    }

    LogEntry GetLogEntry(int log_index) {
        return logs_[GetArrayIndex(log_index)];
    }

    // 获取 150~300ms 的随机超时时间
    int GetRandomTimeout() {
        return jitter_generator_.getJitteredTTL(150, 150);
    }

    // Leader 专属：后台发心跳线程
    void HeartbeatTicker() {
        while (true) {
            // 每隔 50ms 发一次心跳
            std::this_thread::sleep_for(std::chrono::milliseconds(50));

            std::unique_lock<std::mutex> lock(mtx_);
            // 如果我不再是 Leader，立刻退出心跳线程
            if (state_ != NodeState::LEADER) {
                break;
            }
            // 此时带着锁去构建请求，但在真正通过网络发出去之前，我们会在 Broadcast 里面异步处理
            BroadcastAppendEntries();
        }
    }

public:
    // 构造函数：注入 RPC 接口
    RaftNode(int my_id, int total_peers, RaftRpcProvider* rpc_provider) 
        : me_(my_id),
        current_term_(0),
        voted_for_(-1),
        commit_index_(0),
        last_applied_(0),
        peers_size_(total_peers),
        rpc_(rpc_provider),
        wal_(my_id),
        state_(NodeState::FOLLOWER)  { 

        if (wal_.Recver(current_term_, voted_for_, logs_)) {
            std::cout << "Node[" << me_ << "] 从 WAL 恢复了 " << logs_.size() << " 条日志, Term: " << current_term_ << std::endl;
        }
        else {
            current_term_ = 0;
            voted_for_ = -1;
            LogEntry init_log = {0, 0, "INIT"};
            logs_.push_back(init_log);
            wal_.AppendLogs({init_log}); // 将 INIT 日志写入 WAL
            wal_.WriteMeta(current_term_, voted_for_);
        }
        
        next_index_.resize(peers_size_, 1);
        match_index_.resize(peers_size_, 0);
    }

    void ReplayLogs() {
        int saved_log_size = logs_.size();

        std::cout << "Node[" << me_ << "]开始重放WAL日志" << std::endl;

        for (int i = 1; i < saved_log_size; i++) {
            const auto& entry = logs_[i];
            std::string type, key, val;
            ParseCommand(entry.command, type, key, val);

            if (apply_callback_) {
                apply_callback_(type, key, val);
            }

            last_applied_ = i;
            commit_index_ = i;
        }
        std::cout << "Node[" << me_ << "] WAL 重放完成，当前 last_applied: " << last_applied_ << std::endl;
    }

    void SetApplyCallback(std::function<void(std::string, std::string, std::string)> cb) {
        std::lock_guard<std::mutex> lock(mtx_);
        apply_callback_ = cb;
    }

    void SetSaveSnapshotCallback(std::function<std::string()> cb) {
        std::lock_guard<std::mutex> lock(mtx_);
        save_snapshot_callback_ = cb;
    }

    void SetLoadSnapshotCallback(std::function<void(std::string)> cb) {
        std::lock_guard<std::mutex> lock(mtx_);
        load_snapshot_callback_ = cb;
    }

    void SetReadCallback(std::function<std::pair<bool, std::string>(std::string)> cb) {
        std::lock_guard<std::mutex> lock(mtx_);
        read_callback_ = cb;
    }

    void PrintState() {
        std::lock_guard<std::mutex> lock(mtx_);
        std::string role = (state_ == NodeState::LEADER) ? "LEADER" : 
                           (state_ == NodeState::CANDIDATE) ? "CANDIDATE" : "FOLLOWER";
        std::cout << "Node[" << me_ << "] | Role: " << role 
                  << " | Term: " << current_term_ 
                  << " | Log Size: " << logs_.size() - 1 
                  << " | CommitIdx: " << commit_index_ << std::endl;
    }

    // 选举定时器线程 (永远在后台运行)
    void ElectionTicker() {
        while (true) {
            std::this_thread::sleep_for(std::chrono::milliseconds(10));
            std::unique_lock<std::mutex> lock(mtx_);
            
            // Leader 不需要选自己
            if (state_ == NodeState::LEADER) {
                continue;
            }

            auto now = std::chrono::system_clock::now();
            auto duration = std::chrono::duration_cast<std::chrono::milliseconds>(now - last_heartbeat_time_).count();
            
            // 如果超时，触发选举
            if (duration > GetRandomTimeout()) {
                last_heartbeat_time_ = now;
                StartElection();
            }
        }
    }

    // 节点启动入口
    void Start() {
        last_heartbeat_time_ = std::chrono::system_clock::now();
        std::thread(&RaftNode::ElectionTicker, this).detach();
    }

    // 发起选举 (候选人核心逻辑)
    void StartElection() {
        state_ = NodeState::CANDIDATE;
        current_term_ += 1;
        current_leader_id_ = -1; 
        voted_for_ = me_; // 投自己
        wal_.WriteMeta(current_term_, voted_for_);

        // 【修复】使用 shared_ptr 保证异步线程中 votes_received 不会因为离开作用域而变成悬垂指针
        auto votes_received = std::make_shared<int>(1); 

        RequestVoteArgs args;
        args.term = current_term_;
        args.candidateId = me_;
        args.lastLogIndex = logs_.size() - 1;
        args.lastLogTerm = logs_.back().term;

        std::cout << "Node[" << me_ << "] 发起第 " << current_term_ << " 届选举!" << std::endl;

        for (int i = 0; i < peers_size_; i++) {
            if (i == me_) continue;

            // 开启子线程去发 RPC，绝对不能阻塞主线程！
            std::thread([this, i, args, votes_received]() {
                RequestVoteReply reply;

                // 1. 发起 RPC 网络调用 (不需要拿锁，网络可能耗时几百毫秒)
                bool rpc_success = this->rpc_->SendRequestVote(i, args, reply);
                if (!rpc_success) return; // 网络不通，直接返回

                // 2. 收到回复，重新拿锁校验状态
                std::unique_lock<std::mutex> lock(this->mtx_);

                // 如果对方任期比我高，我立刻变回群众
                if (reply.term > this->current_term_) {
                    this->current_term_ = reply.term;
                    this->state_ = NodeState::FOLLOWER;
                    this->voted_for_ = -1;
                    return;
                }

                // 【ABA问题防护】如果我在此期间已经不是 CANDIDATE 了 (比如选上了，或者退位了)，直接丢弃选票
                if (this->state_ == NodeState::CANDIDATE && reply.voteGranted) {
                    (*votes_received) += 1;

                    // 获得多数派选票！
                    if ((*votes_received) > peers_size_ / 2) {
                        std::cout << "Node[" << me_ << "] 获得了 " << (*votes_received) 
                                  << " 票，当选 LEADER！" << std::endl;
                        BecomeLeader();
                    }
                }
            }).detach();
        }
    }

    // 成为 Leader 后的初始化动作
    void BecomeLeader() {
        state_ = NodeState::LEADER;
        for (int i = 0; i < peers_size_; i++) {
            next_index_[i] = logs_.size(); // 盲猜小弟需要最新的日志
            match_index_[i] = 0;
        }

        current_leader_id_ = me_;

        LogEntry noop_entry;
        noop_entry.term = current_term_;
        noop_entry.index = logs_.size();
        noop_entry.command = "NOOP";
        logs_.push_back(noop_entry);
        wal_.AppendLogs({noop_entry});

        std::thread(&RaftNode::HeartbeatTicker, this).detach();
    }

    // 处理拉票请求 (小弟接到传单)
    void HandleRequestVote(const RequestVoteArgs& args, RequestVoteReply& reply) {
        std::lock_guard<std::mutex> lock(mtx_);

        reply.voteGranted = false;
        reply.term = current_term_;

        // 规则 1：你的届数比我还小？滚！
        if (args.term < current_term_) {
            return;
        }

        // 规则 2：你任期比我大，我认怂
        if (args.term > current_term_) {
            current_term_ = args.term;
            state_ = NodeState::FOLLOWER;
            voted_for_ = -1;
            wal_.WriteMeta(current_term_, voted_for_);
        }

        int my_last_index = logs_.size() - 1;
        int my_last_term = logs_.back().term;

        // 规则 3：判断谁的日志更新
        bool is_log_up_to_date = false;
        if (args.lastLogTerm > my_last_term) {
            is_log_up_to_date = true;
        }
        else if (args.lastLogTerm == my_last_term && args.lastLogIndex >= my_last_index) {
            is_log_up_to_date = true;
        }

        // 规则 4：没投过票，且你的日志够新，我就投给你
        if ((voted_for_ == -1 || voted_for_ == args.candidateId) && is_log_up_to_date) {
            reply.voteGranted = true;
            voted_for_ = args.candidateId;
            wal_.WriteMeta(current_term_, voted_for_);
            // 承认你要当大哥，重置我的耐心值
            last_heartbeat_time_ = std::chrono::system_clock::now();
        }

        reply.term = current_term_;
    }

    // 广播心跳 / 日志 (Leader 专属)
    void BroadcastAppendEntries() {
        for (int i = 0; i < peers_size_; i++) {
            if (i == me_) continue;

            if (next_index_[i] <= last_included_index_) {
                SendInstallSnapshot(i);
                continue;
            }

            AppendEntriesArgs args;
            args.term = current_term_;
            args.leaderId = me_;
            args.leaderCommit = commit_index_;

            // 根据小弟的进度，提取要发的数据
            args.prevLogIndex = next_index_[i] - 1;
            args.prevLogTerm = logs_[args.prevLogIndex].term;

            for (int j = next_index_[i]; j < (int)logs_.size(); j++) {
                args.entries.push_back(logs_[j]);
            }

            // 同样，开子线程去发 RPC
            std::thread([this, i, args]() {
                AppendEntriesReply reply;

                // 1. 发起网络 RPC
                bool rpc_success = this->rpc_->SendAppendEntries(i, args, reply);
                if (!rpc_success) return; 

                // 2. 收包后重新拿锁
                std::unique_lock<std::mutex> lock(this->mtx_);

                if (reply.term > this->current_term_) {
                    this->current_term_ = reply.term;
                    this->state_ = NodeState::FOLLOWER;
                    this->voted_for_ = -1;
                    return;
                }

                // 如果此时我已经不是 Leader 了，直接丢弃回复
                if (this->state_ != NodeState::LEADER) return;

                if (reply.success) {
                    // 同步成功，更新进度记录
                    this->match_index_[i] = args.prevLogIndex + args.entries.size();
                    this->next_index_[i] = this->match_index_[i] + 1;
                    
                    for (int N = this->logs_.size() - 1; N > this->commit_index_; N--) {
                        int match_count = 1;
                        for (int k = 0; k < peers_size_; k++) {
                            if (k == me_) continue;
                            if (this->match_index_[k] >= N) {
                                match_count++;
                            }
                        }

                        if (match_count > peers_size_ / 2 && this->logs_[N].term == this->current_term_) {
                            this->commit_index_ = N;
                            this->apply_cond_.notify_one();
                            break;
                        }
                    }
                } else {
                    // 同步失败（日志冲突），往前退一步，下次循环再试
                    // 真实场景会配合快速回退优化 (Fast Backup)
                    this->next_index_[i] -= 1; 
                }
            }).detach();
        }
    }

    // 处理收到的心跳 / 日志 (小弟接到指令)
    void HandleAppendEntries(const AppendEntriesArgs& args, AppendEntriesReply& reply) {
        std::lock_guard<std::mutex> lock(mtx_);

        reply.term = current_term_;
        reply.success = false;

        // 规则 1
        if (args.term < current_term_) {
            return;
        }

        // 规则 2
        if (args.term > current_term_ || state_ == NodeState::CANDIDATE) {
            current_term_ = args.term;
            state_ = NodeState::FOLLOWER;
            voted_for_ = -1;
        }

        // 听到合法大哥的声音，立刻重置耐心！
        last_heartbeat_time_ = std::chrono::system_clock::now();
        current_leader_id_ = args.leaderId;

        // 规则 3：对账失败 (我没那么长)
        if (args.prevLogIndex >= (int)logs_.size()) {
            return;
        }

        // 规则 4：对账失败 (我有那么长，但里面的内容是旧大哥的错误数据)
        if (logs_[args.prevLogIndex].term != args.prevLogTerm) {
            return;
        }

        reply.success = true;

        // 规则 5：追加/覆盖日志
        std::vector<LogEntry> new_entries_to_wal;
        
        for (int i = 0; i < (int)args.entries.size(); i++) {
            int current_idx = args.prevLogIndex + 1 + i;

            if (current_idx < (int)logs_.size() && logs_[current_idx].term != args.entries[i].term) {
                // 有冲突！立刻砍掉内存日志
                logs_.erase(logs_.begin() + current_idx, logs_.end());
                // 【核心】立刻从物理磁盘上砍掉后面的数据！(O(1)级速度)
                wal_.TruncateLog(current_idx); 
            }

            if (current_idx >= (int)logs_.size()) {
                // 将新日志加入内存
                logs_.push_back(args.entries[i]);
                // 收集要落盘的新日志
                new_entries_to_wal.push_back(args.entries[i]); 
            }
        }

        // 批量将新日志落盘并调用 fsync
        if (!new_entries_to_wal.empty()) {
            wal_.AppendLogs(new_entries_to_wal);
        }

        // 规则 6：更新 commit_index
        if (args.leaderCommit > commit_index_) {
            commit_index_ = std::min(args.leaderCommit, (int)(logs_.size() - 1));

            apply_cond_.notify_one();
        }
    }

    void ApplyTicker() {
        while (true) {
            std::vector<LogEntry> logs_to_apply;
            int target_commit = 0;
            {
                std::unique_lock<std::mutex> lock(mtx_);
                apply_cond_.wait(lock, [this]() {
                    return this->commit_index_ > this->last_applied_;
                });

                target_commit = commit_index_;
                for (int i = last_applied_ + 1; i <= commit_index_; i++) {
                    logs_to_apply.push_back(GetLogEntry(i));
                }
            }

            for (const auto& entry : logs_to_apply) {
                std::string cmd = entry.command;
                std::string type, key, val;
                ParseCommand(cmd, type, key, val);

                // 通知 SafeCache
                if (apply_callback_) {
                    apply_callback_(type, key, val);
                }
            }

            {
                std::unique_lock<std::mutex> lock(mtx_);
                last_applied_ = target_commit;
                read_cond_.notify_all();

                if (logs_.size() > 500) {
                    std::cout << "Node[" << me_ << "] 日志数量超过阈值，开始生成 Snapshot 并截断日志..." << std::endl;
                    lock.unlock();
                    TakeSnapshot(last_applied_);
                }
            }
        }
    }

    bool SubmitCommand(std::string command, int& out_index, int& out_term) {
        std::unique_lock<std::mutex> lock(mtx_);

        if (state_ != NodeState::LEADER) {
            return false;
        }

        LogEntry new_entry;
        new_entry.term = current_term_;
        new_entry.index = logs_.size();
        new_entry.command = command;
        logs_.push_back(new_entry);

        wal_.AppendLogs({new_entry});

        out_index = new_entry.index;
        out_term = current_term_;

        std::cout << "Leader[" << me_ << "] 接收到客户端请求: " << command 
                  << "，存入日志行号: " << out_index << std::endl;
        
        return true;
    }

    void ParseCommand(const std::string& cmd, std::string& type, std::string& key, std::string& val) {
        size_t first_space = cmd.find(' ');
        if (first_space == std::string::npos) return;
        type = cmd.substr(0, first_space); // 取出 "PUT" 或 "DEL"
        
        size_t second_space = cmd.find(' ', first_space + 1);
        if (second_space == std::string::npos) { // 如果是 DEL 指令，没有 value
            key = cmd.substr(first_space + 1);
            val = "";
        } else { // 如果是 PUT 指令
            key = cmd.substr(first_space + 1, second_space - first_space - 1);
            val = cmd.substr(second_space + 1);
        }
    }

    int GetLeaderId() {
        std::lock_guard<std::mutex> lock(mtx_);
        return current_leader_id_;
    }

    void TakeSnapshot(int index_to_snapshot) {
        std::lock_guard<std::mutex> lock(mtx_);
        if (index_to_snapshot <= last_included_index_) return;

        // 1. 调用回调，获取状态机完整快照
        std::string snapshot_data = save_snapshot_callback_();

        // 2. 截断内存日志：丢弃 index_to_snapshot 及之前的日志
        int array_idx = GetArrayIndex(index_to_snapshot);
        last_included_term_ = logs_[array_idx].term;
        
        std::vector<LogEntry> new_logs;
        // 保留一条 dummy log 作为占位符，其 term 和 index 为 last_included 
        new_logs.push_back({last_included_term_, index_to_snapshot, "DUMMY"});
        for (int i = array_idx + 1; i < logs_.size(); i++) {
            new_logs.push_back(logs_[i]);
        }
        logs_ = std::move(new_logs);
        last_included_index_ = index_to_snapshot;

        // 3. 将 snapshot_data 和 last_included 写入磁盘文件 (RaftWAL 需要支持 SaveSnapshot)
        wal_.SaveSnapshot(last_included_index_, last_included_term_, snapshot_data);
    }

    void SendInstallSnapshot(int server_id) {
        std::string snapshot_data;
        if (save_snapshot_callback_) {
            snapshot_data = save_snapshot_callback_();
        }

        // 这里我们直接把快照数据放在 AppendEntriesArgs 的 entries 字段里，实际生产环境会单独设计 InstallSnapshot RPC
        AppendEntriesArgs args;
        args.term = current_term_;
        args.leaderId = me_;
        args.leaderCommit = commit_index_;
        args.prevLogIndex = last_included_index_;
        args.prevLogTerm = last_included_term_;
        args.entries.push_back({last_included_term_, last_included_index_, snapshot_data});

        std::thread([this, server_id, args]() {
            AppendEntriesReply reply;
            bool rpc_success = this->rpc_->SendAppendEntries(server_id, args, reply);
            if (!rpc_success) return;

            std::unique_lock<std::mutex> lock(this->mtx_);
            if (reply.term > this->current_term_) {
                this->current_term_ = reply.term;
                this->state_ = NodeState::FOLLOWER;
                this->voted_for_ = -1;
                return;
            }

            if (this->state_ != NodeState::LEADER) return;

            if (reply.success) {
                this->match_index_[server_id] = last_included_index_;
                this->next_index_[server_id] = last_included_index_ + 1;
            }
        }).detach();
    }

    void SendInstallSnapshot(int server_id, const InstallSnapshotArgs& args, InstallSnapshotReply& reply) {
        std::thread([this, server_id, args]() {
            InstallSnapshotReply reply;
            bool rpc_success = this->rpc_->SendInstallSnapshot(server_id, args, reply);
            if (!rpc_success) return;

            std::unique_lock<std::mutex> lock(this->mtx_);
            if (reply.term > this->current_term_) {
                this->current_term_ = reply.term;
                this->state_ = NodeState::FOLLOWER;
                this->voted_for_ = -1;
                return;
            }

            if (this->state_ != NodeState::LEADER) return;

            this->match_index_[server_id] = args.lastIncludedIndex;
            this->next_index_[server_id] = args.lastIncludedIndex + 1;
        }).detach();
    }

    void HandleInstallSnapshot(const InstallSnapshotArgs& args, InstallSnapshotReply& reply) {
        std::lock_guard<std::mutex> lock(mtx_);
        reply.term = current_term_;
        
        // 规则 1：旧大哥的快照我不听
        if (args.term < current_term_) {
            return;
        }
        
        // 承认新大哥
        current_term_ = args.term;
        state_ = NodeState::FOLLOWER;
        last_heartbeat_time_ = std::chrono::system_clock::now(); // 重置耐心
        current_leader_id_ = args.leaderId;

        // 规则 2：如果你发给我的快照还不如我自己新，丢弃
        if (args.lastIncludedIndex <= last_included_index_) {
            return;
        }

        // 更新内存指针
        last_included_index_ = args.lastIncludedIndex;
        last_included_term_ = args.lastIncludedTerm;
        
        // 清空现有的所有冲突日志，装入 dummy 日志
        logs_.clear();
        logs_.push_back({last_included_term_, last_included_index_, "DUMMY"});
        
        commit_index_ = std::max(commit_index_, last_included_index_);
        last_applied_ = std::max(last_applied_, last_included_index_);

        // 核心步骤：将收到的快照直接盖在状态机上
        if (load_snapshot_callback_) {
            load_snapshot_callback_(args.data);
        }

        // 核心步骤：持久化快照到磁盘
        wal_.SaveSnapshot(last_included_index_, last_included_term_, args.data);
    }

    bool LinearizableRead(const std::string& key, std::string& out_val, bool& out_exists) {
        int read_index = 0;
        {
            std::unique_lock<std::mutex> lock(mtx_);
            if (state_ != NodeState::LEADER) return false; 
            
            // 规则1: Leader 必须在当前任期提交至少一条日志才能提供安全读
            if (logs_[commit_index_].term != current_term_) {
                return false;
            }

            // 规则2: 记录当前的 commit_index 为 read_index
            read_index = commit_index_;

            // 规则3: 广播一轮心跳，确认自己还是多数派认可的 Leader
            if (!ConfirmLeadershipSync(lock)) {
                return false; // 失去 Leader 身份、脑裂或心跳超时
            }
        } // 解锁

        // 规则4: 等待状态机的 last_applied 推进到 read_index
        {
            std::unique_lock<std::mutex> lock(mtx_);
            read_cond_.wait(lock, [this, read_index]() {
                return last_applied_ >= read_index;
            });
        }

        // 规则5: 安全地从状态机（缓存）中读取数据
        if (read_callback_) {
            auto res = read_callback_(key);
            out_exists = res.first;
            out_val = res.second;
        }
        return true;
    }

    // 同步确认自己是否依然是多数派认可的合法 Leader
    bool ConfirmLeadershipSync(std::unique_lock<std::mutex>& lock) {
        auto ack_count = std::make_shared<int>(1);
        auto cond = std::make_shared<std::condition_variable>();
        auto is_done = std::make_shared<bool>(false);

        for (int i = 0; i < peers_size_; i++) {
            if (i == me_) continue;

            AppendEntriesArgs args;
            args.term = current_term_;
            args.term = current_term_;
            args.leaderId = me_;
            args.leaderCommit = commit_index_;
            args.prevLogIndex = next_index_[i] - 1;
            args.prevLogTerm = logs_[args.prevLogIndex].term;

            std::thread([this, i, args, ack_count, cond, is_done, term = current_term_]() {
                AppendEntriesReply reply;
                bool rpc_success = this->rpc_->SendAppendEntries(i, args, reply);
                
                std::unique_lock<std::mutex> thread_lock(this->mtx_);
                if (this->current_term_ != term || this->state_ != NodeState::LEADER) return;
                
                // 如果对方回应且任期正确，说明承认我是 Leader
                if (rpc_success && reply.term == term) {
                    (*ack_count)++;
                    if (*ack_count > peers_size_ / 2) {
                        *is_done = true;
                        cond->notify_one();
                    }
                }
            }).detach();
        }

        cond->wait_for(lock, std::chrono::milliseconds(200), [&]() {
            return *is_done || state_ != NodeState::LEADER;
        });

        // 验证唤醒原因：是被多数派确认了，还是因为超时/状态变更
        return *is_done && state_ == NodeState::LEADER;
    }

    bool HandleGetReadIndex(int& out_index) {
        std::unique_lock<std::mutex> lock(mtx_);
        if (state_ != NodeState::LEADER) return false;

        if (logs_[commit_index_].term != current_term_) return false;

        if (ConfirmLeadershipSync(lock)) {
            out_index = commit_index_;
            return true;
        }
        return false;
    }

    bool FollowerRead(const std::string& key, std::string& out_val, bool& out_exists) {
        int read_index = 0;
        int leader_id = -1;

        {
            std::lock_guard<std::mutex> lock(mtx_);
            if (state_ == NodeState::LEADER) {
                return LinearizableRead(key, out_val, out_exists);
            }
            leader_id = current_leader_id_;
        }

        if (leader_id == -1) return false;

        if (!rpc_->GetReadIndex(leader_id, read_index)) {
            return false;
        }

        {
            std::unique_lock<std::mutex> lock(mtx_);
            bool reached = read_cond_.wait_for(lock, std::chrono::milliseconds(500), [this, read_index]() {
                return this->last_applied_ >= read_index;
            });

            if (!reached) return false;
        }

        if (read_callback_) {
            auto res = read_callback_(key);
            out_exists = res.first;
            out_val = res.second;
        }
        return true;
    }

    int GetCurrentTerm() {
        return current_term_;
    }
};

#endif