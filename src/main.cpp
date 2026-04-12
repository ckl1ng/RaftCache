#include "GRpcServer.hpp"
#include "RaftNode.hpp"
#include "SafeCache.hpp"
#include <vector>
#include <thread>
#include <iostream>
#include <chrono>
#include <string>

int main(int argc, char** argv) {
    int my_id = 0;
    if (argc > 1) my_id = std::stoi(argv[1]);

    auto safe_cache = std::make_shared<SafeCache<std::string, std::string>>(32, 100, CacheAlgo::LRU);

    std::unordered_map<int, std::string> peer_addresses = {
        {0, "127.0.0.1:50000"}, {1, "127.0.0.1:50001"}, {2, "127.0.0.1:50002"}
    };
    std::string my_address = peer_addresses[my_id];
    std::unordered_map<int, std::string> other_peers = peer_addresses;
    other_peers.erase(my_id);

    auto grpc_provider = std::make_shared<GRpcServer>(my_address, other_peers);
    auto raft_node = std::make_shared<RaftNode>(my_id, 3, grpc_provider.get());
    grpc_provider->SetRaftNode(raft_node.get());

    // ========================================================
    // 【核心改造】：Raft 状态机的回调，这里是唯一能修改缓存的地方
    // ========================================================
    raft_node->SetApplyCallback([&](std::string type, std::string key, std::string val) {
        if (type == "PUT") {
            // 所有节点走到这里，说明集群已经达成了共识，放心写入缓存
            safe_cache->put(key, val, 600000); // 默认 10 分钟 TTL
        } else if (type == "DEL") {
            safe_cache->remove(key);
        }
    });

    raft_node->SetSaveSnapshotCallback([&]() -> std::string {
        return safe_cache->SerializeToString(); // 需在 SafeCache 实现
    });

    raft_node->SetLoadSnapshotCallback([&](std::string snapshot_str) {
        safe_cache->DeserializeFromString(snapshot_str); // 需在 SafeCache 实现
    });

    raft_node->SetReadCallback([&](std::string key) -> std::pair<bool, std::string>{
        auto val_opt = safe_cache->get(key);
        if (val_opt.has_value()) {
            return {true, val_opt.value()};
        }
        return {false, ""};
    });

    std::cout << ">>> 启动分布式内存数据库节点 [" << my_id << "] <<<" << std::endl;
    grpc_provider->StartServer(); 
    raft_node->ReplayLogs();
    raft_node->Start();  
    
    std::thread apply_thread(&RaftNode::ApplyTicker, raft_node.get());
    apply_thread.detach(); 

    std::this_thread::sleep_for(std::chrono::seconds(2));
  
    // ========================================================
    // 客户端交互逻辑
    // ========================================================
    while (true) {
        std::cout << "\n[输入命令] 1:GET, 2:PUT, 3:DEL, 4:Status" << std::endl;
        int opt;
        if (!(std::cin >> opt)) break;

        if (opt == 1) { // GET 读操作
            std::string key;
            std::cout << "输入 Key: "; std::cin >> key;
            
            std::string val;
            bool exists = false;
            
            // 无论是 Leader 还是 Follower，都统一调用 FollowerRead 接口
            // 该接口内部会自动判断：如果是 Leader 走心跳确认，如果是 Follower 走询问+等待
            if (raft_node->FollowerRead(key, val, exists)) {
                if (exists) {
                    std::cout << "[Hit] 线性一致性读取结果: " << val << std::endl;
                } else {
                    std::cout << "[Miss] 键不存在。" << std::endl;
                }
            } else {
                std::cout << "[失败] 读取失败，可能是由于网络分区或节点进度过慢。" << std::endl;
            }
        }
        else if (opt == 2) { // 写操作 (必须走 Raft)
            std::string key, val;
            std::cout << "输入 Key: "; std::cin >> key;
            std::cout << "输入 Value: "; std::cin >> val;
            
            std::string command = "PUT " + key + " " + val;
            int out_idx, out_term;
            if (raft_node->SubmitCommand(command, out_idx, out_term)) {
                std::cout << "本服务器为leader，等待集群同步..." << std::endl;
            } else {
                int leader_id = raft_node->GetLeaderId();
                if (leader_id == -1) {
                    std::cout << "[拒绝] 当前集群正在选举中，暂时无法处理请求，请稍后再试。" << std::endl;
                } else {
                    std::cout << "[转发] 本地不是 LEADER，正在将请求代理转发至 Leader[" << leader_id << "]..." << std::endl;
                    
                    bool success = false;
                    int actual_leader;
                    bool rpc_ok = grpc_provider->ForwardClientCmd(leader_id, command, success, actual_leader);
                    
                    if (rpc_ok && success) {
                        std::cout << "[成功] 请求已被 Leader[" << leader_id << "] 成功接收并处理！" << std::endl;
                    } else {
                        std::cout << "[失败] 转发失败。可能的原因：网络超时 或 Leader 刚刚发生了切换。" << std::endl;
                    }
                }
            }
        }
        else if (opt == 3) { // 删操作 (必须走 Raft)
            std::string key;
            std::cout << "输入 Key: "; std::cin >> key;
            
            std::string command = "DEL " + key;
            int out_idx, out_term;
            if (raft_node->SubmitCommand(command, out_idx, out_term)) {
                std::cout << "成功向 Leader 提交 DEL 请求，等待集群同步..." << std::endl;
            } else {
                std::cout << "提交失败：当前节点不是 LEADER，请重试。" << std::endl;
            }
        }
        else if (opt == 4) {
            raft_node->PrintState();
        }
    }

    return 0;
}