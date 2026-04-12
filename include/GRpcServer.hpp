#ifndef RPC_SERVER_HPP
#define RPC_SERVER_HPP

#include "Common.hpp"
#include "RaftNode.hpp"
#include "RaftRpcProvider.hpp"
#include "raft.grpc.pb.h"
#include <grpcpp/grpcpp.h>
#include <unordered_map>
#include <memory>
#include <string>
#include <thread>

class GRpcServer : public RaftRpcProvider{
private:
    class RaftServiceImpl final : public raftpb::RaftService::Service {
    private:
        RaftNode* raft_node_;

    public:
        RaftServiceImpl(RaftNode* node) : raft_node_(node) {}

        grpc::Status RequestVote(grpc::ServerContext* context, 
                                const raftpb::RequestVoteArgsMsg* request, 
                                raftpb::RequestVoteReplyMsg* response) override {
            (void)context;
            if (!raft_node_) return grpc::Status(grpc::StatusCode::UNAVAILABLE, "RaftNode not ready");

            // 1. Protobuf -> C++ Struct
            RequestVoteArgs args;
            args.term = request->term();
            args.candidateId = request->candidateid();
            args.lastLogIndex = request->lastlogindex();
            args.lastLogTerm = request->lastlogterm();

            RequestVoteReply reply;

            // 2. 调用本地 RaftNode 处理逻辑
            raft_node_->HandleRequestVote(args, reply);

            // 3. C++ Struct -> Protobuf
            response->set_term(reply.term);
            response->set_votegranted(reply.voteGranted);

            return grpc::Status::OK;
        }

        grpc::Status AppendEntries(grpc::ServerContext* context, 
                                const raftpb::AppendEntriesArgsMsg* request, 
                                raftpb::AppendEntriesReplyMsg* response) override {
            if (!raft_node_) return grpc::Status(grpc::StatusCode::UNAVAILABLE, "RaftNode not ready");

            // 1. Protobuf -> C++ Struct
            AppendEntriesArgs args;
            args.term = request->term();
            args.leaderId = request->leaderid();
            args.prevLogIndex = request->prevlogindex();
            args.prevLogTerm = request->prevlogterm();
            args.leaderCommit = request->leadercommit();

            for (int i = 0; i < request->entries_size(); i++) {
                LogEntry entry;
                entry.term = request->entries(i).term();
                entry.index = request->entries(i).index();
                entry.command = request->entries(i).command();
                args.entries.push_back(entry);
            }

            AppendEntriesReply reply;

            // 2. 调用本地 RaftNode 处理逻辑
            raft_node_->HandleAppendEntries(args, reply);

            // 3. C++ Struct -> Protobuf
            response->set_term(reply.term);
            response->set_success(reply.success);

            return grpc::Status::OK;
        }

        grpc::Status ForwardClientCmd(grpc::ServerContext* context, 
                                    const raftpb::ClientCmdArgsMsg* request, 
                                    raftpb::ClientCmdReplyMsg* response) override {
            if (!raft_node_) return grpc::Status(grpc::StatusCode::UNAVAILABLE, "RaftNode not ready");

            int out_idx, out_term;
            // 尝试在本地提交，如果本地不是 Leader，会返回 false
            bool is_leader = raft_node_->SubmitCommand(request->command(), out_idx, out_term);
            
            response->set_success(is_leader);
            response->set_leader_id(raft_node_->GetLeaderId());
            return grpc::Status::OK;
        }

        grpc::Status InstallSnapshot(grpc::ServerContext* context, 
                                    const raftpb::InstallSnapshotArgs* request, 
                                    raftpb::InstallSnapshotReply* response) override {
            if (!raft_node_) return grpc::Status(grpc::StatusCode::UNAVAILABLE, "RaftNode not ready");

            InstallSnapshotArgs args;
            args.term = request->term();
            args.leaderId = request->leaderid();
            args.lastIncludedIndex = request->lastincludedindex();
            args.lastIncludedTerm = request->lastincludedterm();
            args.data = request->data();

            InstallSnapshotReply reply;
            raft_node_->HandleInstallSnapshot(args, reply); // 稍后在 RaftNode 中实现

            response->set_term(reply.term);
            return grpc::Status::OK;
        }

        grpc::Status ForwardClientRead(grpc::ServerContext* context, 
                                    const raftpb::ClientReadArgsMsg* request, 
                                    raftpb::ClientReadReplyMsg* response) override {
            if (!raft_node_) return grpc::Status(grpc::StatusCode::UNAVAILABLE, "RaftNode not ready");

            std::string value;
            bool exists = false;
            // 调用 RaftNode 提供的 ReadIndex 安全读取接口
            bool is_leader = raft_node_->LinearizableRead(request->key(), value, exists);
            
            response->set_success(is_leader);
            response->set_leader_id(raft_node_->GetLeaderId());
            if (is_leader) {
                response->set_value(value);
                response->set_exists(exists);
            }
            return grpc::Status::OK;
        }

        grpc::Status GetReadIndex(grpc::ServerContext* context, 
                                const raftpb::ReadIndexArgs* request, 
                                raftpb::ReadIndexReply* response) override {
            int index = 0;
            // 调用 RaftNode 中新实现的获取 ReadIndex 逻辑
            bool ok = raft_node_->HandleGetReadIndex(index);
            
            response->set_success(ok);
            response->set_read_index(index);
            response->set_term(raft_node_->GetCurrentTerm());
            return grpc::Status::OK;
        }
    };

    RaftNode* raft_node_;
    std::string server_address_;
    std::unique_ptr<grpc::Server> server_;

    std::unordered_map<int, std::unique_ptr<raftpb::RaftService::Stub>>stubs_;

public:
    GRpcServer(const std::string& my_address, const std::unordered_map<int, std::string>& peer_addresses) 
        : raft_node_(nullptr), server_address_(my_address) {
        
        // 初始化到其他节点的连接客户端
        for (const auto& peer : peer_addresses) {
            int peer_id = peer.first;
            std::string address = peer.second;
            auto channel = grpc::CreateChannel(address, grpc::InsecureChannelCredentials());
            stubs_[peer_id] = raftpb::RaftService::NewStub(channel);
        }
    }

    ~GRpcServer() {
        if (server_) {
            server_->Shutdown();
        }
    }

    void SetRaftNode(RaftNode* node) {
        raft_node_ = node;
    }

    void StartServer() {
        std::thread([this]() {
            RaftServiceImpl service(this->raft_node_);
            grpc::ServerBuilder builder;
            
            builder.AddListeningPort(this->server_address_, grpc::InsecureServerCredentials());
            builder.RegisterService(&service);
            
            this->server_ = builder.BuildAndStart();
            std::cout << "[GRpcServer] Server listening on " << this->server_address_ << std::endl;
            
            this->server_->Wait();
        }).detach();
    }

    bool SendRequestVote(int server_id, const RequestVoteArgs& args, RequestVoteReply& reply) override {
        if (stubs_.find(server_id) == stubs_.end()) return false;

        raftpb::RequestVoteArgsMsg pb_args;
        pb_args.set_term(args.term);
        pb_args.set_candidateid(args.candidateId);
        pb_args.set_lastlogindex(args.lastLogIndex);
        pb_args.set_lastlogterm(args.lastLogTerm);

        raftpb::RequestVoteReplyMsg pb_reply;
        grpc::ClientContext context;
        
        // 设置超时时间：Raft 网络请求不能无限阻塞，设置 50ms 超时
        std::chrono::system_clock::time_point deadline = std::chrono::system_clock::now() + std::chrono::milliseconds(50);
        context.set_deadline(deadline);

        grpc::Status status = stubs_[server_id]->RequestVote(&context, pb_args, &pb_reply);

        if (status.ok()) {
            reply.term = pb_reply.term();
            reply.voteGranted = pb_reply.votegranted();
            return true;
        }
        return false;
    }

    bool SendAppendEntries(int server_id, const AppendEntriesArgs& args, AppendEntriesReply& reply) override {
        if (stubs_.find(server_id) == stubs_.end()) return false;

        raftpb::AppendEntriesArgsMsg pb_args;
        pb_args.set_term(args.term);
        pb_args.set_leaderid(args.leaderId);
        pb_args.set_prevlogindex(args.prevLogIndex);
        pb_args.set_prevlogterm(args.prevLogTerm);
        pb_args.set_leadercommit(args.leaderCommit);

        // 拷贝日志项
        for (const auto& entry : args.entries) {
            raftpb::LogEntryMsg* pb_entry = pb_args.add_entries();
            pb_entry->set_term(entry.term);
            pb_entry->set_index(entry.index);
            pb_entry->set_command(entry.command);
        }

        raftpb::AppendEntriesReplyMsg pb_reply;
        grpc::ClientContext context;
        
        // 设置超时时间
        std::chrono::system_clock::time_point deadline = std::chrono::system_clock::now() + std::chrono::milliseconds(50);
        context.set_deadline(deadline);

        grpc::Status status = stubs_[server_id]->AppendEntries(&context, pb_args, &pb_reply);

        if (status.ok()) {
            reply.term = pb_reply.term();
            reply.success = pb_reply.success();
            return true;
        }
        return false;
    }

    bool ForwardClientCmd(int server_id, const std::string& command, bool& success, int& leader_id) override {
        if (stubs_.find(server_id) == stubs_.end()) return false;

        raftpb::ClientCmdArgsMsg pb_args;
        pb_args.set_command(command);

        raftpb::ClientCmdReplyMsg pb_reply;
        grpc::ClientContext context;
        
        // 客户端请求可以稍微等久一点，设为 500ms
        std::chrono::system_clock::time_point deadline = std::chrono::system_clock::now() + std::chrono::milliseconds(500);
        context.set_deadline(deadline);

        grpc::Status status = stubs_[server_id]->ForwardClientCmd(&context, pb_args, &pb_reply);

        if (status.ok()) {
            success = pb_reply.success();
            leader_id = pb_reply.leader_id();
            return true;
        }
        return false;
    }

    bool ForwardClientRead(int server_id, const std::string& key, bool& success, int&leader_id, std::string& value, bool& exists) override {
        if (stubs_.find(server_id) == stubs_.end()) return false;

        raftpb::ClientReadArgsMsg pb_args;
        pb_args.set_key(key);

        raftpb::ClientReadReplyMsg pb_reply;
        grpc::ClientContext context;
        context.set_deadline(std::chrono::system_clock::now() + std::chrono::milliseconds(500));
        
        grpc::Status status = stubs_[server_id]->ForwardClientRead(&context, pb_args, &pb_reply);

        if (status.ok()) {
            success = pb_reply.success();
            leader_id = pb_reply.leader_id();
            value = pb_reply.value();
            exists = pb_reply.exists();
            return true;
        }
        return false;
    }

    bool SendInstallSnapshot(int server_id, const InstallSnapshotArgs& args, InstallSnapshotReply& reply) override {
        if (stubs_.find(server_id) == stubs_.end()) return false;

        raftpb::InstallSnapshotArgs pb_args;
        pb_args.set_term(args.term);
        pb_args.set_leaderid(args.leaderId);
        pb_args.set_lastincludedindex(args.lastIncludedIndex);
        pb_args.set_lastincludedterm(args.lastIncludedTerm);
        pb_args.set_data(args.data);

        raftpb::InstallSnapshotReply pb_reply;
        grpc::ClientContext context;

        // 设置超时时间
        std::chrono::system_clock::time_point deadline = std::chrono::system_clock::now() + std::chrono::milliseconds(500);
        context.set_deadline(deadline);

        grpc::Status status = stubs_[server_id]->InstallSnapshot(&context, pb_args, &pb_reply);

        if (status.ok()) {
            reply.term = pb_reply.term();
            return true;
        }
        return false;
    }

    bool GetReadIndex(int server_id, int& out_index) override {
        if (stubs_.find(server_id) == stubs_.end()) return false;

        raftpb::ReadIndexArgs pb_args;
        pb_args.set_cluster_id(0);

        raftpb::ReadIndexReply pb_reply;
        grpc::ClientContext context;

        std::chrono::system_clock::time_point deadline = std::chrono::system_clock::now() + std::chrono::milliseconds(100);
        context.set_deadline(deadline);

        grpc::Status status = stubs_[server_id]->GetReadIndex(&context, pb_args, &pb_reply);

        // 只有网络成功，并且对方真的确认了自己是 Leader，才返回 true
        if (status.ok() && pb_reply.success()) {
            out_index = pb_reply.read_index();
            return true;
        }
        return false;
    }
};

#endif
