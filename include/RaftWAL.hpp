#ifndef RAFT_WAL_HPP
#define RAFT_WAL_HPP

#include "Common.hpp"
#include <string>
#include <vector>
#include <iostream>
#include <fcntl.h>
#include <unistd.h>
#include <sys/stat.h>
#include <cstring>
#include <cstdint>

class RaftWAL {
private:
    int meta_fd_;
    int log_fd_;
    int node_id_;
    std::vector<off_t> log_offsets_;

    struct LogHeader {
        int term;
        int index;
        uint32_t cmd_len;
    };

public:
    RaftWAL(int node_id) {
        std::string meta_name = "raft_meta_" + std::to_string(node_id) + ".bin";
        std::string log_name = "raft_log_" + std::to_string(node_id) + ".wal";

        meta_fd_ = open(meta_name.c_str(), O_RDWR | O_CREAT | O_SYNC, 0644);
        log_fd_ = open(log_name.c_str(), O_RDWR | O_CREAT, 0644);

        if (meta_fd_ < 0 || log_fd_ < 0) {
            std::cerr << "错误，无法打开WAL文件" << std::endl;
            exit(1);
        }
    }

    ~RaftWAL() {
        close(meta_fd_);
        close(log_fd_);
    }

    // 1. 恢复阶段 (节点启动时调用)
    bool Recver(int& out_term, int& out_voted_for, std::vector<LogEntry>& out_logs) {
        int meta_data[2] = {0, -1};
        lseek(meta_fd_, 0, SEEK_SET);
        ssize_t r = read(meta_fd_, meta_data, sizeof(meta_data));
        if (r == sizeof(meta_data)) {
            out_term = meta_data[0];
            out_voted_for = meta_data[1];
        }
        else {
            out_term = 0;
            out_voted_for = -1;
        }

        out_logs.clear();
        log_offsets_.clear();
        lseek(log_fd_, 0, SEEK_SET);
        
        while (true) {
            off_t current_offset = lseek(log_fd_, 0, SEEK_CUR);
            LogHeader header;

            if (read(log_fd_, &header, sizeof(LogHeader)) != sizeof(LogHeader)) {
                break;
            }

            std::string cmd;
            cmd.resize(header.cmd_len);
            if (read(log_fd_, &cmd[0], header.cmd_len) != header.cmd_len) {
                break;
            }

            log_offsets_.push_back(current_offset);
            out_logs.push_back({header.term, header.index, cmd});
        }

        off_t valid_end_offset = lseek(log_fd_, 0, SEEK_CUR);
        ftruncate(log_fd_, valid_end_offset);

        return out_logs.size() > 0;
    }

    // 2. 运行时阶段：保存 Meta (Term, VotedFor)
    void WriteMeta(int term, int voted_for) {
        int meta_data[2] = {term, voted_for};
        lseek(meta_fd_, 0, SEEK_SET);
        write(meta_fd_, meta_data, sizeof(meta_data));
    }

    // 3. 运行时阶段：截断冲突日志 (非常关键！)
    void TruncateLog(int index) {
        if (index < log_offsets_.size()) {
            off_t truncate_point = log_offsets_[index];
            ftruncate(log_fd_, truncate_point);
            lseek(log_fd_, truncate_point, SEEK_SET);
            log_offsets_.resize(index);
        }
    }

    void AppendLogs(const std::vector<LogEntry>& new_logs) {
        if (new_logs.empty()) return;

        lseek(log_fd_, 0, SEEK_END);

        for (const auto& log : new_logs) {
            off_t current_offset = lseek(log_fd_, 0, SEEK_CUR);
            log_offsets_.push_back(current_offset);

            LogHeader header = {log.term, log.index, (uint32_t)log.command.size()};

            write(log_fd_, &header, sizeof(LogHeader));
            write(log_fd_, log.command.data(), header.cmd_len);
        }

        fsync(log_fd_);
    }

    /**
     * 4. 运行时阶段：保存快照 (可选功能，后续实现)
     *    设计思路：快照文件命名为 "raft_snapshot_{node_id}.bin"，内容格式为 [last_included_index (4 bytes)][last_included_term (4 bytes)][snapshot_data (剩余部分)]
     *    其中 snapshot_data 是状态
     */
    bool LoadSnapshot(int& out_last_index, int& out_last_term, std::string& out_data) {
        std::string snapshot_name = "raft_snapshot_" + std::to_string(node_id_) + ".bin";   
        int fd = open(snapshot_name.c_str(), O_RDONLY);
        if (fd < 0) return false; // 没有快照文件

        int meta[2];
        if (read(fd, meta, sizeof(meta)) != sizeof(meta)) {
            close(fd);
            return false;
        }
        out_last_index = meta[0];
        out_last_term = meta[1];

        off_t file_size = lseek(fd, 0, SEEK_END);
        lseek(fd, sizeof(meta), SEEK_SET);
        size_t data_size = file_size - sizeof(meta);

        out_data.resize(data_size);
        read(fd, &out_data[0], data_size);
        close(fd);
        return true;
    }

    void SaveSnapshot(int last_included_index, int last_included_term, const std::string& snapshot_data) {
        std::string snapshot_name = "raft_snapshot_" + std::to_string(node_id_) + ".bin";   
        int fd = open(snapshot_name.c_str(), O_RDWR | O_CREAT | O_TRUNC, 0644);
        if (fd < 0) {
            std::cerr << "错误，无法打开快照文件" << std::endl;
            return;
        }

        int meta[2] = {last_included_index, last_included_term};
        write(fd, meta, sizeof(meta));
        write(fd, snapshot_data.data(), snapshot_data.size());
        fsync(fd);
        close(fd);

        // 快照保存后，可以安全地截断 WAL 中的旧日志
    }
};

#endif