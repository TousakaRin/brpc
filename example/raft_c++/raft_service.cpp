// test raft example


#include <butil/fast_rand.h>

DEFINE_int32(heatbeats_herz, 20, "heatbeats times for each election duration");
DEFINE_string(servers_path, "./service_list",
    "service of all service in cluster, note that every must have different port");
DEFINE_int32(election_duration_ms, 5000, "timeout for each election");

namespace raft {

class RequestForVoteDone : public google::protobuf::Closure {
public:
    RequestForVoteDone(RaftServiceImpl* service) : service_(service) {}

    RequestVoteReq* req() {
        return &req_;
    }
    RequestVoteResp* resp() {
        return &resp_;
    }
    brpc::Controller* cntl() {
        return &cntl_;
    }

    virtual void Run() override {
        std::unique_ptr<RequestForVoteDone> self_guard;
        //
    }

private:
    RequestVoteReq req_;
    RequestVoteResp resp_;
    brpc::Controller cntl_;
    RaftServiceImpl service_;
};

RaftServiceImpl::RaftServiceImpl() :
    role_(ROLE_FOLLOWER),
    id_(FLAGS_port),
    commit_index_(0),
    last_applied_(0),
{
    StartElectionTimer();
}

struct timespec RaftServiceImpl::NextElectionTimeSpec() {
    uint64_t next_election_duration = FLAGS_election_duration_ms / 2 +
        butil::fast_rand_less_than(FLAGS_election_duration_ms / 2);
    return butil::milliseconds_from_now(next_election_duration);
}

void RaftServiceImpl::AppendEntries(google::protobuf::RpcController* cntl_base,
                                          const AppendEntriesReq* req,
                                          AppendEntriesResp* resp,
                                          google::protobuf::Closure* done) {
    brpc::ClosureGuard done_guard(done);
    brpc::Controller *cntl = static_cast<brpc::Controller*>(cntl_base);

    LOG(INFO) << "received AppendEntries from: " << cntl->remote_side();
    bool new_leader_comming = false;

    std::unique_lock<std::mutex> lock_guard(mutex_);
    resp->set_term(rsm_.current_term());

    if (req->term() < rsm_.current_term()) {
        resp->set_success(false);

        LOG(INFO) << "leader's term is less than local term " << rsm_.current_term();
        TRACEPRINTF("leader's term is less than local term %d", rsm_.current_term());
        return;
    }

    if (req->term() > rsm_.current_term()) {
        rsm_.SetCurrentTerm(req->term());
        if (role_ != ROLE_FOLLOWER) {
            TurnsToFollowerLocked();
        }
    }

    const size_t log_size = rsm_.log_size();
    if (log_size <= req->prev_log_index()) {
        resp->set_success(false);

        LOG(INFO) << "no enough logs at local side: " << log_size;
        TRACEPRINTF("no enough logs at local side %lu", log_size);
        return;
    }

    if (rsm_.log(req->prev_log_index())->term() != req->prev_log_term()) {
        resp->set_success(false);

        LOG(INFO) << "term conflicts: " << rsm_.current_term()
            << "(local) vs " << req->prev_log_term() << "(remote)";
        TRACEPRINTF("term conflicts %d(local) vs %d(remote)",
                    rsm_.current_term(),
                    req->prev_log_term());
        return;
    }

    // note: only the conflicted entries should be truncated, here simply
    // truncate all entries after req->prev_log_index()
    if (log_size > req->prev_log_index() + 1) {
        rsm_.TruncateLogAfter(req->prev_log_index() + 1);

        LOG(INFO) << "local log after " << req->prev_log_index() << "is tuncated";
        TRACEPRINTF("local log after %lu is truncated", req->prev_log_index());
    }

    if (req->entries_size() == 0) {
        LOG(INFO) << "received heartbeat message from " << cntl->remote_side();
        TRACEPRINTF("received heartbeat");
    }

    for (int i = 0; i < req->entries_size(); i++) {
        rsm_.AppendEntryToFile(req->entries(i));
    }

    LOG(INFO) << "appended " << req->entries_size() << " logs from leader";
    TRACEPRINTF("appended %lu logs from leader", req->entries_size());

    if (req->leader_commit() > commit_index_) {
        commit_index_ = std::min(req->leader_commit(), rsm_.log_size());

        LOG(INFO) << "update commit index to " << commit_index_;
        TRACEPRINTF("update commit index to %lu", commit_index_);
    }

    if (last_applied_ < commit_index_) {
        LOG(INFO) << "apply logs [" << last_applied_ + 1 << ", " << commit_index_ + 1 << "]";
        TRACEPRINTF("apply logs [%lu, %lu)", last_applied_ + 1, commit_index_ + 1);
        // apply logs at range [last_applied_ + 1, commit_index_ + 1)
        rsm_.ApplyLogs(last_applied_ + 1, commit_index_ + 1);
        last_applied_ = commit_index_;
    }
}

void RaftServiceImpl::RequestVote(google::protobuf::RpcController* cntl_base,
                                        const RequestVoteReq* req,
                                        RequestVoteResp* resp,
                                        google::protobuf::Closure* done) {
    brpc::ClosureGuard done_guard(done);
    brpc::Controller *cntl = static_cast<brpc::Controller*>(cntl_base);

    LOG(INFO) << "received RequestVote from: " << cntl->remote_side();

    std::unique_lock<std::mutex> lock_guard(mutex_);
    resp->set_term(rsm_.current_term());
    if (req->term() < rsm_.current_term()) {
        resp->set_vote_granted(false);

        LOG(INFO) << "candidate's term is less than: " << rsm_.current_term();
        TRACEPRINTF("candidate's term is less than: %d", rsm_.current_term());
        return;
    }

    if (req->term() > rsm_.current_term()) {
        TurnsToFollower();
        rsm_.SetCurrentTerm(req->term());
    }

    if (rsm_.voted_for() != ReplicatedStateMachine::kVotedForNone &&
        rsm_.voted_for() != req->candidate_id()) {
        resp->set_vote_granted(false);

        LOG(INFO) << "already voted for " << rsm_.voted_for();
        TRACEPRINTF(" already voted for %d", rsm_.voted_for());
        return;
    }

    // it is fine it there is no log at local side
    if (!EntryNewerThan(rsm_.last_log(),
                        req->last_log_term(), req->last_log_index())) {
        rsm_.SetVotedFor(req->candidate_id());
        resp->set_vote_granted(true);

        LOG(INFO) << "voted for " << req->candidate_id();
        TRACEPRINTF("voted for %d", req->candidate_id());
    } else {
        resp->set_vote_granted(false);

        LOG(INFO) << "local log is newer, reject vote";
        TRACEPRINTF("local log is newer, reject voted");
    }
}

void RaftServiceImpl::RunCommand(google::protobuf::RpcController* cntl_base,
                                       const RunCommandReq* req,
                                       RunCommandResp* resp,
                                       google::protobuf::Closure* done) {
    brpc::ClosureGuard done_guard(done);

    brpc::Controller *cntl = static_cast<brpc::Controller*>(cntl_base);
    (void)cntl;
    std::unique_lock<std::mutex> lock_guard(mutex_);
    LOG(INFO) << __func__;
}

void RaftServiceImpl::TurnsToFollowerLocked() {
    CHECK(role_ != ROLE_FOLLOWER);

    LOG(INFO) << Role_name(role_) << " ----> " << Role_name(ROLE_FOLLOWER);

    if (role_ == ROLE_LEADER) {
        StartElectionTimer();
    }
    role_ = ROLE_FOLLOWER;
}

void RaftServiceImpl::TurnsToCandidateLocked() {
    CHECK(role_ == ROLE_FOLLOWER);
    LOG(INFO) << Role_name(role_) << " ----> " << Role_name(ROLE_CANDIDATE);
    role_ = ROLE_CANDIDATE;

    for (size_t i = 0; i < others_.size(); i++) {

    }
}


void StartElectionTimer() {
    std::unqiue_ptr<IssueHeartbeatTask> heatbeat(
        new IssueHeartbeatTask(this, rsm_.current_term()));

    brpc::PeriodicTaskManager::StartTaskAt(heartbeat.release(), NextElectionTimeSpec());
}


}  // raft
