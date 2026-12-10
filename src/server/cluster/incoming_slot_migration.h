// Copyright 2023, DragonflyDB authors.  All rights reserved.
// See LICENSE for licensing terms.
//
#pragma once

#include "helio/util/fiber_socket_base.h"
#include "server/cluster/cluster_defs.h"
#include "server/execution_state.h"

namespace dfly {
class Service;
}

namespace dfly::cluster {
class ClusterShardMigration;

// The main entity on the target side that manage slots migration process
// Manage connections between the target and source node,
// manage migration process state and data
class IncomingSlotMigration {
 public:
  IncomingSlotMigration(std::string source_id, Service* se, SlotRanges slots);
  ~IncomingSlotMigration();

  // A FLOW can switch threads before it starts reading. Bind it to the INIT that accepted it.
  struct FlowInfo {
    MigrationState state;
    size_t shard_count;
    uint64_t generation;
  };

  FlowInfo GetFlowInfo() const {
    util::fb2::LockGuard lk(state_mu_);
    return {state_, shard_flows_.size(), generation_};
  }

  // process data from FDLYMIGRATE FLOW cmd
  // executes until Stop called or connection closed
  void StartFlow(uint32_t shard, uint64_t generation, util::FiberSocketBase* source);

  // Waits until all flows got FIN opcode and returns the state: C_FINISHED only if this attempt
  // joined, C_FATAL or C_PAUSED if the migration can't finish, any other if the timeout is reached
  // or the flows were stopped
  // After Join we still can get data due to error situation
  [[nodiscard]] MigrationState Join(long attempt);

  // Stop and join the migration, can be called even after migration is finished
  void Stop();

  // Start a new attempt under the config lock after stopping any previous attempt.
  void Init(uint32_t shards_num);

  // Applies the "paused" flag of the cluster config. Pausing moves an unfinished migration to
  // C_PAUSED, stops the flows and keeps the received data. Resuming moves it to C_SYNC, so the
  // next INIT discards the data and restarts the migration.
  void SetPaused(bool paused) ABSL_LOCKS_EXCLUDED(state_mu_);

  MigrationState GetState() const {
    util::fb2::LockGuard lk(state_mu_);
    return state_;
  }

  const SlotRanges& GetSlots() const {
    return slots_;
  }

  const std::string& GetSourceID() const {
    return source_id_;
  }

  // Switch to  FATAL state and store error message
  void ReportFatalError(dfly::GenericError err) ABSL_LOCKS_EXCLUDED(state_mu_, error_mu_) {
    errors_count_.fetch_add(1, std::memory_order_relaxed);
    util::fb2::LockGuard lk_state(state_mu_);
    util::fb2::LockGuard lk_error(error_mu_);
    state_ = MigrationState::C_FATAL;
    last_error_ = std::move(err);
  }

  void ReportError(dfly::GenericError err) ABSL_LOCKS_EXCLUDED(state_mu_, error_mu_) {
    errors_count_.fetch_add(1, std::memory_order_relaxed);
    util::fb2::LockGuard lk_state(state_mu_);
    util::fb2::LockGuard lk_error(error_mu_);
    if (state_ != MigrationState::C_FATAL)
      last_error_ = std::move(err);
  }

  std::string GetErrorStr() const ABSL_LOCKS_EXCLUDED(error_mu_) {
    util::fb2::LockGuard lk(error_mu_);
    return last_error_.Format();
  }

  size_t GetErrorsCount() const {
    return errors_count_.load(std::memory_order_relaxed);
  }

  size_t GetKeyCount() const;

  void Pause(bool pause);

 private:
  std::string source_id_;
  Service& service_;
  std::vector<std::unique_ptr<ClusterShardMigration>> shard_flows_;
  SlotRanges slots_;
  ExecutionState cntx_;

  mutable util::fb2::Mutex error_mu_;
  dfly::GenericError last_error_ ABSL_GUARDED_BY(error_mu_);
  std::atomic<size_t> errors_count_ = 0;

  mutable util::fb2::Mutex state_mu_;
  MigrationState state_ ABSL_GUARDED_BY(state_mu_) = MigrationState::C_CONNECTING;

  // when migration is finished we need to store number of migrated keys
  // because new request can add or remove keys and we get incorrect statistic
  size_t keys_number_ = 0;

  uint64_t generation_ ABSL_GUARDED_BY(state_mu_) = 0;
  util::fb2::BlockingCounter bc_;

  // Readers stay active after releasing the LSN barrier, until Start() finishes its cleanup.
  util::fb2::BlockingCounter active_flows_{0};
};

}  // namespace dfly::cluster
