#ifndef REFT_RPC_PROVIDER_HPP
#define REFT_RPC_PROVIDER_HPP

#include "Common.hpp"

// RPC 通信接口

class RaftRpcProvider {
public:
    RaftRpcProvider() = default;
    virtual ~RaftRpcProvider() = default;
    // 发送拉票请求。返回 bool 表示网络是否连通
    virtual bool SendRequestVote(int server_id, const RequestVoteArgs& args, RequestVoteReply& reply) = 0;
    // 发送日志/心跳请求。返回 bool 表示网络是否连通
    virtual bool SendAppendEntries(int server_id, const AppendEntriesArgs& args, AppendEntriesReply& reply) = 0;
    virtual bool ForwardClientCmd(int server_id, const std::string& command, bool& success, int& leader_id) = 0;
    virtual bool SendInstallSnapshot(int server_id, const InstallSnapshotArgs& args, InstallSnapshotReply& reply) = 0;
    virtual bool ForwardClientRead(int server_id, const std::string& key, bool& success, int& leader_id, std::string& value, bool& exists) = 0;
    virtual bool GetReadIndex(int server_id, int& out_index) = 0;
};


#endif