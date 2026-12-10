// Copyright 2023, DragonflyDB authors.  All rights reserved.
// See LICENSE for licensing terms.
//

#include "server/cluster/incoming_slot_migration.h"

#include <absl/cleanup/cleanup.h>
#include <absl/strings/str_cat.h>

#include "base/cycle_clock.h"
#include "base/flags.h"
#include "base/logging.h"
#include "cluster_utility.h"
#include "facade/service_interface.h"
#include "facade/socket_utils.h"
#include "server/error.h"
#include "server/journal/executor.h"
#include "server/journal/serializer.h"
#include "server/journal/tx_executor.h"
#include "server/main_service.h"
#include "util/fibers/synchronization.h"

namespace rng = std::ranges;

ABSL_DECLARE_FLAG(int, migration_finalization_timeout_ms);
ABSL_FLAG(uint32_t, slot_migration_throttle_us, 0,
          "Incoming migration throttle time in us, we throttle every 100us of migration commands "
          "processing, 0 to disable. Recommended value is 20. Values more than 50 can "
          "significantly reduce migration speed.");

namespace dfly::cluster {

using namespace std;
using namespace util;
using namespace facade;

// ClusterShardMigration manage data receiving in slots migration process.
// It is created per shard on the target node to initiate FLOW step.
class ClusterShardMigration {
 public:
  ClusterShardMigration(uint32_t shard_id, Service* service, IncomingSlotMigration* in_migration,
                        util::fb2::BlockingCounter bc)
      : source_shard_id_(shard_id),
        is_finished_(false),
        socket_(nullptr),
        service_(*service),
        executor_(service),
        in_migration_(in_migration),
        bc_(bc) {
  }

  void Pause(bool pause) {
    pause_ = pause;
  }

  void Start(ExecutionState* cntx, util::FiberSocketBase* source) ABSL_LOCKS_EXCLUDED(mu_) {
    {
      util::fb2::LockGuard lk(mu_);
      if (is_finished_) {
        return;
      }
      is_finished_ = true;
      socket_ = source;
    }

    absl::Cleanup cleanup([this]() ABSL_LOCKS_EXCLUDED(mu_) {
      util::fb2::LockGuard lk(mu_);
      socket_ = nullptr;
    });
    JournalReader reader{source, 0};
    TransactionReader tx_reader;
    uint64_t last_sleep = base::CycleClock::Now();
    const uint64_t sleep_interval_cycles = base::CycleClock::FromUsec(100);

    const uint64_t throttle_us = absl::GetFlag(FLAGS_slot_migration_throttle_us);
    TransactionData tx_data;
    while (cntx->IsRunning()) {
      if (pause_) {
        ThisFiber::SleepFor(100ms);
        continue;
      }

      bool success = tx_reader.NextTxData(&reader, cntx, &tx_data);
      if (!success) {
        if (auto err = cntx->GetError(); err) {
          LOG(WARNING) << "Error reading from migration socket for shard " << source_shard_id_
                       << ": " << err.Format()
                       << ", socket state: " << GetSocketInfo(source->native_handle());
        }
        break;
      }

      while (tx_data.opcode == journal::Op::LSN) {
        VLOG(2) << "Attempt to finalize flow " << source_shard_id_ << " attempt " << tx_data.lsn;
        last_attempt_.store(tx_data.lsn);
        bc_->Dec();  // we can Join the flow now
        // if we get new data, attempt is failed
        if (success = tx_reader.NextTxData(&reader, cntx, &tx_data); !success) {
          VLOG(1) << "Finalized flow " << source_shard_id_;
          return;
        }

        if (in_migration_->GetState() == MigrationState::C_FATAL) {
          VLOG(1) << "Flow finalization " << source_shard_id_
                  << " canceled due memory limit reached";
          return;
        }
        if (!tx_data.command.empty()) {
          VLOG(1) << "Flow finalization failed " << source_shard_id_ << " by "
                  << tx_data.command.Front();
        } else {
          VLOG(1) << "Flow finalization failed " << source_shard_id_ << " by opcode "
                  << (int)tx_data.opcode;
        }

        bc_->Add();  // the flow isn't finished so we lock it again
      }
      if (tx_data.opcode == journal::Op::PING) {
        // TODO check about ping logic
      } else {
        auto err = ExecuteTx(std::move(tx_data), cntx);
        // Break incoming slot migration if command reported OOM
        if (err == std::errc::not_enough_memory) {
          cntx->ReportError(std::string{kIncomingMigrationOOM});
          in_migration_->ReportFatalError(std::string{kIncomingMigrationOOM});
          break;
        }
      }
      if (throttle_us && base::CycleClock::Now() - last_sleep > sleep_interval_cycles) {
        cancelled_.WaitFor(chrono::microseconds(throttle_us));
        last_sleep = base::CycleClock::Now();
      }
    }

    VLOG(2) << "Flow " << source_shard_id_ << " canceled";
    bc_->Dec();  // we should provide ability to join the flow
  }

  std::error_code Cancel() {
    cancelled_.Notify();
    util::fb2::LockGuard lk(mu_);
    if (socket_ != nullptr) {
      return socket_->proactor()->Await([s = socket_]() {
        if (s->IsOpen()) {
          auto ec = s->Shutdown(SHUT_RDWR);  // Does not Close(), only forbids further I/O.
          LOG_IF(WARNING, ec) << "Error shutting down socket for shard migration: " << ec.message()
                              << ", socket state: " << GetSocketInfo(s->native_handle());
          return ec;
        }
        return std::error_code();
      });
    }
    if (!is_finished_) {
      is_finished_ = true;
      bc_->Dec();  // we should provide ability to join the flow if the Start() wasn't called
    }

    return {};
  }

  long GetLastAttempt() const {
    return last_attempt_.load();
  }

 private:
  std::error_code ExecuteTx(TransactionData&& tx_data, ExecutionState* cntx) {
    if (!cntx->IsRunning()) {
      return {};
    }

    std::string error;

    // Replay skips ACL checks, so allow only write commands and PING, which older sources stream.
    const CommandId* cid = service_.FindCmd(tx_data.command.Front());
    if (!cid || (!cid->IsJournaled() && cid->name() != "PING")) {
      error = absl::StrCat(tx_data.command[0], " is not allowed in cluster migration");
    } else if (!tx_data.IsGlobalCmd()) {
      facade::DispatchResult res = executor_.Execute(tx_data.dbid, tx_data.command);
      if (res == facade::DispatchResult::OK)
        return {};
      if (res == facade::DispatchResult::OOM)
        return make_error_code(errc::not_enough_memory);
      error = absl::StrCat("Failed to replay migration command in db ", tx_data.dbid);
    } else {
      // TODO check which global commands should be supported
      error = absl::StrCat("We don't support command: ", tx_data.command[0],
                           " in cluster migration process.");
    }

    LOG(ERROR) << error;
    cntx->ReportError(error);
    in_migration_->ReportError(error);
    return {};
  }

  uint32_t source_shard_id_;
  util::fb2::Mutex mu_;
  bool is_finished_ ABSL_GUARDED_BY(mu_);
  util::FiberSocketBase* socket_ ABSL_GUARDED_BY(mu_);
  const Service& service_;
  JournalExecutor executor_;
  IncomingSlotMigration* in_migration_;
  util::fb2::BlockingCounter bc_;
  atomic_long last_attempt_{-1};
  atomic_bool pause_ = false;
  fb2::Done cancelled_;
};

IncomingSlotMigration::IncomingSlotMigration(string source_id, Service* se, SlotRanges slots)
    : source_id_(std::move(source_id)), service_(*se), slots_(std::move(slots)), bc_(0) {
}

IncomingSlotMigration::~IncomingSlotMigration() {
}

void IncomingSlotMigration::Pause(bool pause) {
  util::fb2::LockGuard lk(state_mu_);
  VLOG(1) << "Pausing migration " << pause;
  for (auto& flow : shard_flows_) {
    flow->Pause(pause);
  }
}

MigrationState IncomingSlotMigration::Join(long attempt) {
  auto [generation, barrier] = [this] {
    util::fb2::LockGuard lk(state_mu_);
    return pair{generation_, bc_};
  }();
  const absl::Time start = absl::Now();
  const absl::Duration timeout =
      absl::Milliseconds(absl::GetFlag(FLAGS_migration_finalization_timeout_ms));

  // A failed attempt must not return C_FINISHED left by a previous attempt whose ACK was lost,
  // or the ACK would confirm a barrier that failed
  const auto fail = [this] {
    ReportError(GenericError("Can't join migration in time"));
    const MigrationState state = GetState();
    return state == MigrationState::C_FINISHED ? MigrationState::C_ERROR : state;
  };

  while (true) {
    const absl::Time now = absl::Now();
    const absl::Duration passed = now - start;
    LOG_EVERY_T(INFO, 30) << "Checking whether to continue with join " << passed << " vs "
                          << timeout;
    if (passed >= timeout) {
      LOG(WARNING) << "Can't join migration in time for " << source_id_;
      return fail();
    }

    // if data was sent after LSN, WaitFor() always returns false so to reduce wait time
    // we check current state and if WaitFor false but GetLastAttempt() == attempt
    // the Join is failed and we can return
    const auto remaining_time = absl::ToInt64Milliseconds(timeout - passed);
    const auto wait_time = (remaining_time > 100 ? 100 : remaining_time) * 1ms;

    bool is_attempt_correct;
    {
      util::fb2::LockGuard lk(state_mu_);
      is_attempt_correct = rng::all_of(
          shard_flows_, [attempt](const auto& flow) { return flow->GetLastAttempt() == attempt; });
    }

    auto wait_res = barrier->WaitFor(wait_time);
    {
      util::fb2::LockGuard lk(state_mu_);

      // An ACK waiting on the previous INIT cannot finalize the replacement flows.
      if (generation != generation_) {
        return MigrationState::C_ERROR;
      }

      // OOM and a pause end the attempt, and so do flows stopped e.g. by a pause or an error: they
      // can't get the LSN or data after it anymore, so only a new INIT can finish the migration,
      // and WaitFor() wouldn't block anymore. A finished migration still confirms repeated ACKs.
      if (state_ == MigrationState::C_FATAL || state_ == MigrationState::C_PAUSED ||
          (state_ != MigrationState::C_FINISHED && !cntx_.IsRunning())) {
        return state_;
      }
      if (is_attempt_correct && wait_res) {
        state_ = MigrationState::C_FINISHED;
        keys_number_ = cluster::GetKeyCount(slots_);
        return state_;
      }
    }
    if (is_attempt_correct) {
      LOG(WARNING) << "Can't join migration because of data after LSN for " << source_id_;
      return fail();
    }

    // The flows haven't read this attempt's LSN yet. If they released the barrier at a previous
    // attempt's LSN, WaitFor() returns without yielding, so sleep to let them read it.
    if (wait_res) {
      ThisFiber::SleepFor(1ms);
    }
  }
}

void IncomingSlotMigration::Stop() {
  {
    util::fb2::LockGuard lk(state_mu_);
    string_view log_state = state_ == MigrationState::C_FINISHED ? "Finishing" : "Cancelling";
    LOG(INFO) << log_state << " incoming migration of slots " << slots_.ToString();
    cntx_.Cancel();

    for (auto& flow : shard_flows_) {
      if (auto err = flow->Cancel(); err) {
        VLOG(1) << "Error during flow Stop: " << err;
      }
    }
  }

  // Cancellation prevents new readers from registering. Existing readers may still need
  // state_mu_ to report an error, even after the finalization barrier reached zero.
  active_flows_->Wait();
}

void IncomingSlotMigration::Init(uint32_t shards_num) {
  util::fb2::LockGuard lk(state_mu_);
  DCHECK(state_ != MigrationState::C_PAUSED);
  DCHECK(active_flows_->IsCompleted());
  cntx_.Reset(nullptr);
  state_ = MigrationState::C_SYNC;

  ++generation_;
  bc_ = BlockingCounter(shards_num);
  shard_flows_.resize(shards_num);
  for (unsigned i = 0; i < shards_num; ++i) {
    shard_flows_[i].reset(new ClusterShardMigration(i, &service_, this, bc_));
  }
}

void IncomingSlotMigration::SetPaused(bool paused) {
  {
    util::fb2::LockGuard lk(state_mu_);
    if (!paused) {
      if (state_ == MigrationState::C_PAUSED) {
        state_ = MigrationState::C_SYNC;
      }
      return;
    }
    if (state_ != MigrationState::C_CONNECTING && state_ != MigrationState::C_SYNC) {
      return;
    }
    state_ = MigrationState::C_PAUSED;
  }
  Stop();
}

void IncomingSlotMigration::StartFlow(uint32_t shard, uint64_t generation,
                                      util::FiberSocketBase* source) {
  ClusterShardMigration* flow;
  {
    util::fb2::LockGuard lk(state_mu_);
    if (generation != generation_ || !cntx_.IsRunning() || shard >= shard_flows_.size()) {
      return;
    }
    active_flows_->Add();
    flow = shard_flows_[shard].get();
  }

  flow->Start(&cntx_, source);
  active_flows_->Dec();

  VLOG(1) << "Incoming flow " << shard
          << (GetState() == MigrationState::C_FINISHED ? " finished " : " cancelled ") << "for "
          << source_id_;
  if (GetState() == MigrationState::C_FATAL) {
    Stop();
  }
}

size_t IncomingSlotMigration::GetKeyCount() const {
  {
    util::fb2::LockGuard lk(state_mu_);
    if (state_ == MigrationState::C_FINISHED) {
      return keys_number_;
    }
  }

  return cluster::GetKeyCount(slots_);
}

}  // namespace dfly::cluster
