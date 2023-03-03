namespace raft {

/*
 *                           new leader comming
 *     +-------------------------------------------------------------+
 *     |                                                             |
 *     v      election timeout                   win                 |
 *  Follower --------------------->  Candidate ---+-----> Leader ----+
 *     |                                |  ^      |
 *     |                                |  |      | loss
 *     |                                |  |      |
 *     +--------------------------------+  +------+
 *            new leader comming
 *
 */
class RaftServiceImpl : public RaftService {
public:
    RaftServiceImpl();
    virtual void AppendEntries(google::protobuf::RpcController* cntl_base,
                               const AppendEntriesReq* req,
                               AppendEntriesResp* resp,
                               google::protobuf::Closure* done) override;

    virtual void RequestVote(google::protobuf::RpcController *cntl_base,
                             const RequestVoteReq* req,
                             RequestVoteResp* resp,
                             google::protobuf::Closure* done) override;

    virtual void RunCommand(google::protobuf::RpcController* cntl_base,
                            const RunCommandReq* req,
                            RunCommandResp* resp,
                            google::protobuf::Closure* done) override;

    void OnEelectionTimeout();

private:
    void TurnsToFollowerLocked();
    void TurnsToCandidateLocked();
    void TurnsToLeaderLocked();

    void StartElectionTimer();
    struct timespec NextElectionTimeSpec() const;

    class IssueHeartbeatTask : public brpc::PeriodicTask {
    public:
        IssueHeartbeatTask(RaftServiceImpl* service) : service_(service) {}
        virtual ~IssueHeartbeatTask() override = default;
        virtual bool OnTriggeringTask(timespec* next_abstime) override {
            return service_->IssueHeartbeat(next_abstime, term_);
        }
        virtual void OnDestroyingTask() override {
            std::unique_ptr<IssueHeartbeatTask> self_guard(this);
        }

    private:
        RaftServiceImpl *service_;
        uint32_t term_;
    };

    class ElectionTask : public brpc::PeriodicTask {
    public:
        ElectionTask(RaftServiceImpl* service) : service_(service) {}
        virtual ~ElectionTask() override = default;
        virtual bool OnTriggeringTask(timespec* next_abstime) override {
            return service_->OnEelectionTimeout(&next_abstime, term_)
        }
        virtual void OnDestroyingTask() override {
            std::unique_ptr<ElectionTask> self_gurad(this);
        }

    private:
        RaftServiceImpl *service_;
        uint32_t term_;
    }

private:
    Role role_;
    int id_;
    uint64_t commit_index_;
    uint64_t last_applied_;

    bthread_timer_t election_timer_;
    bthread_timer_t heartbeat_timer_;

    std::mutex mutex_;
    std::vector<std::unique_ptr<brpc::Channel>> others_;
};

bool EntryNewerThan(const Entry* lhs, uint32_t term, uint64_t id) {
    if (lhs->term() != term) {
        return lhs->term() > term;
    }
    return lhs->id() > id;
}

bool EntryNewerThan(const Entry* lhs, const Entry* rhs) {
    return EntryNewerThan(lhs, rhs->term(), rhs->id());
}

}  // namespace raft


