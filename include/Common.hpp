#ifndef COMMON_HPP
#define COMMON_HPP
#include <iostream>
#include <vector>

// ==========================================
// 1. 基础数据结构与定义
// ==========================================

enum class NodeState {
    FOLLOWER,
    CANDIDATE,
    LEADER
};

struct LogEntry {
    int term;           // 产生这条日志时的任期号
    int index;          // 日志在整个日志数组中的全局索引
    std::string command;// 具体操作，例如 "PUT key value" 或 "DEL key"
};

// RPC 请求/回复结构体保持不变...
struct RequestVoteArgs {
    int term;           
    int candidateId;    
    int lastLogIndex;   
    int lastLogTerm;    
};

struct RequestVoteReply {
    int term;           
    bool voteGranted;   
};

struct AppendEntriesArgs {
    int term;             
    int leaderId;         
    int prevLogIndex;     
    int prevLogTerm;      
    std::vector<LogEntry> entries; 
    int leaderCommit;     
};

struct AppendEntriesReply {
    int term;             
    bool success;         
};

struct InstallSnapshotArgs {
    int term;
    int leaderId;
    int lastIncludedIndex;
    int lastIncludedTerm;
    std::string data;
};

struct InstallSnapshotReply {
    int term;
};

#endif