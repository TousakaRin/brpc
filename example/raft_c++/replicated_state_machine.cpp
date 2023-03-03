#include "replicated_state_machine.h"

#include <butil/sys_byteorder.h>
#include <butil/files/file_path.h>

DECLARE_int32(port);

const int32_t raft::ReplicatedStateMachine::kVotedForNone;
const int32_t raft::ReplicatedStateMachine::kInvalidVotedFor;
const uint32_t raft::ReplicatedStateMachine::kInvalidTerm;

std::ostream& raft::operator<<(std::ostream& os, const raft::ReplicatedStateMachine& rsm) {
    rsm.PrintTo(os);
    return os;
}

raft::ReplicatedStateMachine::ReplicatedStateMachine()
    : current_term_(kInvalidTerm),
      voted_for_(kInvalidVotedFor) {
    char file_name[64];
    snprintf(file_name, sizeof(file_name), "service_state.%d", FLAGS_port);

    file_.Initialize(butil::FilePath(file_name),
                     butil::File::FLAG_OPEN_ALWAYS |
                     butil::File::FLAG_READ |
                     butil::File::FLAG_WRITE);
    if (!file_.IsValid()) {
        LOG(FATAL) << "failed to create " << file_name;
    }

    butil::File::Info info;
    if (!file_.GetInfo(&info)) {
        LOG(FATAL) << "failed to get file info";
    }

    if (info.is_directory) {
        LOG(FATAL) << file_name << "is a directory";
    }

    if (info.size == 0) {
        SetCurrentTerm(0);
        SetVotedFor(kVotedForNone);
        AppendEntryToFile(raft::OP_CODE_INIT, "dummy key");
        LOG(INFO) << "fist time to start: " << *this;
    } else {
        LoadFromFile();
    }
}

void raft::ReplicatedStateMachine::SetCurrentTerm(uint32_t current_term) {
    assert(current_term_ != current_term);

    current_term_ = current_term;
    current_term = butil::ByteSwapToLE32(current_term);
    const int nwrite = file_.Write(CurrentTermPos(),
        reinterpret_cast<const char*>(&current_term), sizeof(current_term));
    if (nwrite != sizeof(current_term)) {
        LOG(FATAL) << "IO error: " << file_.error_details() << " nwrite: " << nwrite;
    }
    if (file_.Seek(butil::File::FROM_END, 0) == -1) {
        LOG(FATAL) << "IO error";
    }
}

void raft::ReplicatedStateMachine::SetVotedFor(int32_t voted_for) {
    assert(voted_for_ != voted_for);
    voted_for_ = voted_for;
    voted_for = butil::ByteSwapToLE32(voted_for);
    const int nwrite = file_.Write(VotedForPos(),
        reinterpret_cast<const char*>(&voted_for), sizeof(voted_for));
    if (nwrite != sizeof(voted_for)) {
        LOG(FATAL) << "IO error";
    }
    if (file_.Seek(butil::File::FROM_END, 0) == -1) {
        LOG(FATAL) << "IO error";
    }
}

void raft::ReplicatedStateMachine::AppendEntryToFile(std::unique_ptr<Entry> entry) {
    if (log_.size() == 0) {
        entry->set_id(0);
    } else {
        entry->set_id(last_log()->id() + 1);
    }
    const long size = entry->ByteSizeLong();
    CHECK(size < INT_MAX);

    // wirte size
    int32_t le_size = butil::ByteSwapToLE32(size);
    if (file_.WriteAtCurrentPos(reinterpret_cast<const char*>(&le_size), sizeof(le_size))
        != sizeof(le_size)) {
        LOG(FATAL) << "IO error" << size;
    }

    // wirte message
    buffer_.resize(size);
    entry->SerializeWithCachedSizesToArray(buffer_.data());
    if (file_.WriteAtCurrentPos(reinterpret_cast<const char*>(buffer_.data()), buffer_.size())
        != static_cast<int>(buffer_.size())) {
        LOG(FATAL) << "IO error" << le_size;
    }
    log_.push_back(std::move(entry));
}

void raft::ReplicatedStateMachine::LoadFromFile() {
    int nread;

    nread = file_.ReadAtCurrentPos(reinterpret_cast<char*>(&current_term_),
                                   sizeof(current_term_));
    if (nread != sizeof(current_term_)) {
        LOG(FATAL) << "IO error";
    }
    current_term_ = butil::ByteSwapToLE32(current_term_);

    nread = file_.ReadAtCurrentPos(reinterpret_cast<char*>(&voted_for_),
                                   sizeof(voted_for_));
    if (nread != sizeof(voted_for_)) {
        LOG(FATAL) << "IO error";
    }
    voted_for_ = butil::ByteSwapToLE32(voted_for_);

    int32_t message_size;
    off_t offset;
    for (;;) {
        nread = file_.ReadAtCurrentPos(reinterpret_cast<char*>(&message_size),
                                       sizeof(message_size));
        if (nread < 0) {
            LOG(FATAL) << "IO error";
        }

        if (nread == 0) {
            break;
        }

        if (static_cast<size_t>(nread) < sizeof(message_size)) {
            // handle this error, truncate file
            LOG(ERROR) << "invalid message size " << nread;
            offset = file_.Seek(butil::File::FROM_END, -nread);
            if (offset < 0) {
                LOG(FATAL) << "IO error";
            }
            if (!file_.SetLength(offset)) {
                LOG(FATAL) << "IO error";
            }
            break;
        }

        std::unique_ptr<raft::Entry> entry(new raft::Entry);
        message_size = butil::ByteSwapToLE32(message_size);
        buffer_.resize(message_size);
        google::protobuf::io::CodedInputStream input(buffer_.data(), buffer_.size());
        nread = file_.ReadAtCurrentPos(reinterpret_cast<char *>(buffer_.data()), buffer_.size());
        if (nread < 0) {
            LOG(FATAL) << "IO error";
        }
        if (nread < message_size ||
            !entry->MergeFromCodedStream(&input) ||
            !input.ConsumedEntireMessage()) {
            // handle this error, truncate file
            LOG(ERROR) << "got a invalid message with size " << message_size;
            offset = file_.Seek(butil::File::FROM_END, -(nread + sizeof(message_size)));
            if (offset < 0) {
                LOG(FATAL) << "IO error";
            }
            if (!file_.SetLength(offset)) {
                LOG(FATAL) << "IO error";
            }
            break;
        }
        log_.push_back(std::move(entry));
    }

    if (log_.empty()) {
        AppendEntryToFile(raft::OP_CODE_INIT, "dummy key");
    }
    LOG(INFO) << "load logs from file: " << *this;
}

void raft::ReplicatedStateMachine::TruncateLogAfter(size_t size) {
    assert(log_.size() >= size + 1);

    off_t offset = 0;
    for (size_t i = size; i < log_.size(); i++) {
        const Entry *entry = log(i);
        offset += sizeof(uint32_t);
        offset += entry->ByteSizeLong();
    }
    if (file_.Seek(butil::File::FROM_END, -offset) < 0) {
        LOG(FATAL) << "IO error";
    }
    log_.resize(size + 1);
}

void raft::ReplicatedStateMachine::ApplyLogs(uint64_t from, uint64_t to) {
    size_t i = 0;
    for (; i < log_.size(); i++) {
        if (log_[i].id() == from) {
            break;
        }
    }
    // Must find this log
    CHECK(i < log_.size());
    for (; i < log_.size() && log_[i].id() < to; i++) {
        ApplyLog(i);
    }
}

void raft::ReplicatedStateMachine::ApplyLog(size_t i) {
    CHECK(i < log_.size());
    switch (log_[i].op_code()) {
    case raft::OP_CODE_UPDATE:
        kv_[log_[i].key()] = log_[i].value();
        break;

    case raft::OP_CODE_DELETE:
        auto it = kv_.find(log_[i].value());
        if (it != kv_.end()) {
            kv_.earse(it);
        }
        break;

    default:
        LOG(FATAL) << "unknown opcode " << log_[i].op_code();
    }
}
