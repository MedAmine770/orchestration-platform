#pragma once

// The job table and state machine (DESIGN.md §5, §6): the only code that
// changes job state. Pure logic on the io thread. Every event takes `now`, and
// the messages it wants sent are queued as effects that the caller drains with
// take_effects() and delivers. So tests drive it with no sockets or sleeps, and
// persistence (milestone 7) can commit a transition before anything is sent.

#include <chrono>
#include <cstdint>
#include <functional>
#include <map>
#include <optional>
#include <set>
#include <string>
#include <string_view>
#include <utility>
#include <variant>
#include <vector>

#include "orch/coordinator_metrics.hpp"
#include "orch/protocol.hpp"
#include "orch/registry.hpp"
#include "orch/scheduler.hpp"

namespace orch {

enum class JobState {
    queued,         // an eligible node exists; waiting for a free slot
    unschedulable,  // no eligible node is connected; waiting for one to join
    assigned,       // assign sent; waiting for ack (T_ack)
    starting,       // acked; worker is pulling / creating the container (T_start)
    running,
    succeeded,
    failed,
    lost,
    cancelled,
};
std::string_view to_string(JobState state) noexcept;
bool is_terminal(JobState state) noexcept;

// One placement of a job on a node. Every placement is a new attempt, rejects
// included, so attempt numbers are strictly increasing (the fencing token).
struct Attempt {
    std::uint32_t number = 0;
    NodeId node;
    Clock::time_point assigned_at;
    // DESIGN.md §11. Queue wait and start latency start at the job's latest
    // entry into QUEUED; dispatch starts when the assign is sent.
    std::optional<Clock::duration> queue_wait;        // QUEUED → assign sent
    std::optional<Clock::duration> dispatch_latency;  // assign sent → ack
    std::optional<Clock::duration> start_latency;     // QUEUED → started
    std::optional<bool> image_pulled;
    // In flight across a coordinator restart: its latencies would include the
    // outage, so none are recorded for it.
    bool spans_restart = false;
    // Empty while current. Then: rejected, ack_timeout, start_timeout,
    // node_dead, succeeded, failed or cancelled.
    std::string outcome;
};

struct Job {
    JobId id;
    std::optional<std::string> idempotency_key;
    protocol::JobSpec spec;
    std::uint32_t max_retries = 0;

    JobState state = JobState::queued;
    std::string reason;              // why the job is where it is, for humans
    std::uint32_t attempt = 0;       // the current attempt's number (0: never placed)
    std::uint32_t retries_used = 0;  // the budget; only infrastructure failures spend it
    std::set<NodeId> rejected_by;    // never offered the job again
    std::optional<NodeId> node;      // set while ASSIGNED, STARTING or RUNNING
    std::optional<std::int32_t> exit_code;

    Clock::time_point submitted_at;
    Clock::time_point queued_at;  // latest entry into QUEUED
    // T_ack in ASSIGNED, T_start in STARTING, the run deadline in RUNNING.
    std::optional<Clock::time_point> deadline;
    // When the current attempt started running. Wall-clock time, because it has to
    // mean something to the process that takes over after a restart.
    std::optional<std::chrono::system_clock::time_point> started_at;
    std::vector<Attempt> attempts;
    std::uint64_t seq = 0;  // submission order, for the FIFO scan
};

// One state change, for the durable history (the store's job_events table).
struct Transition {
    JobId job_id;
    JobState state = JobState::queued;
    std::uint32_t attempt = 0;
    std::optional<NodeId> node;
    std::string reason;
};

struct SendAssign {
    NodeId node;
    protocol::Assign message;
    bool operator==(const SendAssign&) const = default;
};
struct SendCancel {
    NodeId node;
    protocol::Cancel message;
    bool operator==(const SendCancel&) const = default;
};
// Close the node's connection: it was declared dead while its socket stayed
// open (a hung process or a half-open TCP connection).
struct Disconnect {
    NodeId node;
    bool operator==(const Disconnect&) const = default;
};
using Effect = std::variant<SendAssign, SendCancel, Disconnect>;

struct JobsConfig {
    Clock::duration ack_timeout = std::chrono::seconds(2);
    Clock::duration start_timeout = std::chrono::seconds(120);
    std::uint32_t default_max_retries = 2;
    // The worker enforces max_runtime_s. If nothing is heard this long after that,
    // the job fails: a stuck worker that keeps sending heartbeats must not hold it
    // forever. It covers delivering results, which happens before `finished`.
    Clock::duration run_grace = std::chrono::seconds(120);
    std::function<std::chrono::system_clock::time_point()> wall_clock =
        std::chrono::system_clock::now;
    // Failure detection (DESIGN.md §10), measured from a node's last heartbeat.
    Clock::duration suspect_after = std::chrono::seconds(3);  // no new placements
    Clock::duration dead_after = std::chrono::seconds(5);     // its jobs are requeued
    // After a coordinator restart: how long in-flight jobs wait for their
    // worker to reclaim them before they are requeued (DESIGN.md §8.3).
    Clock::duration recovery_window = std::chrono::seconds(10);
};

struct Submission {
    JobId id;  // generated by the caller, so tests are deterministic
    protocol::JobSpec spec;
    std::optional<std::string> idempotency_key;
    std::optional<std::uint32_t> max_retries;
};

enum class MessageResult {
    accepted,
    stale,    // not the current (job, attempt, node): counted, and running work is cancelled
    ignored,  // the current attempt, but not valid in the job's state (e.g. a duplicate ack)
};

enum class CancelResult { cancelled, already_cancelled, already_terminal, not_found };

class Jobs {
  public:
    Jobs(JobsConfig config, Registry& registry, const PlacementPolicy& policy,
         CoordinatorMetrics& metrics);

    struct Submitted {
        const Job& job;
        bool created;  // false: an idempotency-key replay returned the original job
    };
    Submitted submit(Submission submission, Clock::time_point now);
    CancelResult cancel(const JobId& id, Clock::time_point now);

    // On hello. `running` is what the worker says it is still running; it is
    // reconciled against what the coordinator placed there (DESIGN.md §7.3).
    void node_joined(const NodeId& id, protocol::Capabilities capabilities, std::uint32_t slots,
                     Clock::time_point now, const std::vector<protocol::JobRef>& running = {});
    // The connection closed: its jobs fail as infrastructure failures.
    void node_lost(const NodeId& id, Clock::time_point now);
    void heartbeat(const NodeId& id, Clock::time_point now);

    MessageResult on_ack(const NodeId& from, const protocol::Ack& msg, Clock::time_point now);
    MessageResult on_reject(const NodeId& from, const protocol::Reject& msg, Clock::time_point now);
    MessageResult on_started(const NodeId& from, const protocol::Started& msg,
                             Clock::time_point now);
    MessageResult on_finished(const NodeId& from, const protocol::Finished& msg,
                              Clock::time_point now);

    // Fires expired T_ack / T_start / run timers and heartbeat deadlines. The caller
    // arms one timer for next_deadline() and calls tick() when it fires.
    void tick(Clock::time_point now);
    std::optional<Clock::time_point> next_deadline() const;

    // After a coordinator restart (DESIGN.md §8.3): rebuilds the table from its
    // durable records. Waiting jobs are queued again. In-flight jobs wait up to
    // recovery_window for their worker to reclaim them through hello.running;
    // tick() requeues the rest once the window closes.
    void restore(std::vector<Job> jobs, Clock::time_point now);

    // Jobs changed since the last call, and the transitions that changed them.
    // The caller makes these durable before sending take_effects()' messages
    // (DESIGN.md §8.2). The pointers are valid until the next event.
    struct Changes {
        std::vector<const Job*> jobs;
        std::vector<Transition> transitions;
        bool empty() const noexcept { return jobs.empty() && transitions.empty(); }
    };
    Changes take_changes();

    // Messages to send, in order. Empties the queue.
    std::vector<Effect> take_effects() { return std::exchange(effects_, {}); }

    const Job* find(const JobId& id) const;
    const std::map<JobId, Job>& jobs() const noexcept { return jobs_; }

  private:
    Job* fence(const NodeId& from, const protocol::JobRef& ref, std::string_view type,
               bool cancel_if_stale);
    void enter(Job& job, JobState state);
    void leave(Job& job);
    void set_state(Job& job, JobState state);
    JobState waiting_state(Job& job, Clock::time_point now);
    void enqueue(Job& job, Clock::time_point now);
    void place(Job& job, const NodeId& node, Clock::time_point now);
    void unplace(Job& job, std::string_view outcome, bool send_cancel);
    void infrastructure_failure(Job& job, std::string_view reason, bool send_cancel,
                                Clock::time_point now);
    // still_running: the worker may be working on it, so it is told to stop.
    void finish(Job& job, JobState terminal, std::string reason, bool still_running = false);
    Clock::duration run_allowance(const Job& job) const;
    void fail_node(const NodeId& id, Clock::time_point now);
    void check_heartbeats(Clock::time_point now);
    void check_recovery(Clock::time_point now);
    void reevaluate_waiting(Clock::time_point now);
    void schedule(Clock::time_point now);
    bool has_eligible_node(const Job& job) const;
    bool any_free_slot() const;

    JobsConfig config_;
    Registry& registry_;
    const PlacementPolicy& policy_;
    CoordinatorMetrics& metrics_;

    std::map<JobId, Job> jobs_;
    std::map<std::string, JobId> by_idempotency_key_;
    // Indexes kept in step with job.state by enter()/leave() only.
    std::set<std::pair<std::uint64_t, JobId>> queue_;  // QUEUED, in submission order
    std::set<JobId> unschedulable_;
    std::set<JobId> timed_;  // ASSIGNED, STARTING or RUNNING
    std::vector<Effect> effects_;
    std::uint64_t next_seq_ = 0;

    std::set<JobId> dirty_;                // changed since take_changes()
    std::vector<Transition> transitions_;  // since take_changes()
    // In-flight jobs restored after a restart, not yet reclaimed by their
    // worker, with the end of their recovery window.
    std::map<JobId, Clock::time_point> recovering_;
};

}  // namespace orch
