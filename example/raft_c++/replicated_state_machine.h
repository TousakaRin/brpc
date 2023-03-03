// test raft example
//

#include <butil/files/file.h>
#include <vector>
#include <unordered_map>
#include <memory>
#include <memory>

#include "raft.pb.h"

namespace raft {

class ReplicatedStateMachine {
public:
    ReplicatedStateMachine();

    // a tracky here, the paper says that log index should start from 1,
    // but we start it with 0 here, and let the first log always initialized
    // with term 0, so we can handle other logic more easy.
    const Entry* log(size_t i) {
        return log_[i].get();
    }

    size_t log_size() const {
        return log_.size();
    }

    // log_.size() always greater than 0
    const Entry* last_log() {
        return log_.back().get();
    }

    int32_t voted_for() const {
        return voted_for_;
    }

    uint32_t current_term() const {
        return current_term_;
    }

    void ApplyLogs(uint64_t commit_index);

    void SetCurrentTerm(uint32_t term);

    void SetVotedFor(int32_t voted_for);

    void TruncateLogAfter(size_t size);

    void AppendEntryToFile(std::unique_ptr<Entry> entry);

    void AppendEntryToFile(const Entry& from) {
        std::unique_ptr<Entry> entry(new Entry);
        entry->CopyFrom(from);
        return AppendEntryToFile(std::move(entry));
    }

    void AppendEntryToFile(OpCode op_code, std::string key) {
        assert(op_code == OP_CODE_INIT || op_code == OP_CODE_DELETE);

        std::unique_ptr<Entry> entry(new Entry);
        entry->set_term(current_term_);
        entry->set_op_code(op_code);
        entry->set_key(std::move(key));
        return AppendEntryToFile(std::move(entry));
    }

    void AppendEntryToFile(OpCode op_code, std::string key, std::string value) {
        assert(op_code != OP_CODE_INIT && op_code != OP_CODE_DELETE);

        std::unique_ptr<Entry> entry(new Entry);
        entry->set_term(current_term_);
        entry->set_op_code(op_code);
        entry->set_key(std::move(key));
        entry->set_value(std::move(value));
        return AppendEntryToFile(std::move(entry));
    }

    void PrintTo(std::ostream& os) const {
        os << "[Service State -- term: " << current_term_
            << ", voted for: " << voted_for_
            << ", entries: " << log_.size() << " --]";
    }

    static const int32_t kVotedForNone = -1;
    static const int32_t kInvalidVotedFor = INT_MAX;
    static const uint32_t kInvalidTerm = UINT_MAX;

private:
    constexpr size_t CurrentTermPos() const {
        return 0;
    }

    constexpr size_t VotedForPos() const {
        return CurrentTermPos() + sizeof(current_term_);
    }

    void LoadFromFile();

    uint32_t current_term_;
    int32_t voted_for_;
    std::vector<std::unique_ptr<Entry>> log_;
    std::vector<size_t> log_offset_;
    std::vector<uint8_t> buffer_;
    butil::File file_;
    std::map<std::string, std::string> kv_;
};

std::ostream& operator<<(std::ostream& os, const ReplicatedStateMachine& rsm);

}  // namespace raft
