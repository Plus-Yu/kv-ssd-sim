// A metadata-only driver for the pinned wheel's MasterService. No transfer
// engine is started and the addresses mounted below are never dereferenced.
#include "master_service.h"
#include "storage_backend.h"

#include <atomic>
#include <chrono>
#include <ctime>
#include <limits>
#include <iostream>
#include <set>
#include <sstream>

namespace {
std::atomic<int64_t> elapsed_ns{0};
thread_local bool virtual_retry_clock = false;
constexpr int64_t epoch_ns = 1700000000000000000LL;
}  // namespace

// The child executable exports this symbol to the Mooncake DSO. The parent
// Python process, its scheduler, and the host keep their own clocks.
std::chrono::system_clock::time_point std::chrono::system_clock::now() noexcept {
    return time_point(std::chrono::nanoseconds(epoch_ns + elapsed_ns.load()));
}

// Only the service dispatch thread runs the native promotion tracker in virtual time.
std::chrono::steady_clock::time_point std::chrono::steady_clock::now() noexcept {
    if (virtual_retry_clock) return time_point(std::chrono::nanoseconds(elapsed_ns.load()));
    timespec ts{};
    clock_gettime(CLOCK_MONOTONIC, &ts);
    return time_point(std::chrono::seconds(ts.tv_sec) + std::chrono::nanoseconds(ts.tv_nsec));
}

namespace mooncake::test {
// The pinned upstream header explicitly friends this test/driver interface.
class MasterServiceTestPeer {
   public:
    static void TakeClockOwnership(MasterService& m) {
        m.eviction_running_ = false;
        m.client_monitor_running_ = false;
        m.eviction_thread_.join();
        m.client_monitor_thread_.join();
    }
    static StorageUsage Usage(const MasterService& m) {
        return m.segment_manager_.GetMemoryUsage();
    }
    static bool HasOffload(const MasterService& m, const UUID& client) {
        auto access = m.local_ssd_manager_.FindClient(client);
        if (!access) throw std::logic_error("missing mounted local SSD");
        auto& mailbox = access->record->mailbox;
        MutexLocker lock(&mailbox.mutex_);
        return !mailbox.pending_offloads_.empty();
    }
    static bool HasPromotion(const MasterService& m, const UUID& client) {
        auto access = m.local_ssd_manager_.FindClient(client);
        auto& mailbox = access->record->mailbox;
        MutexLocker lock(&mailbox.mutex_);
        return !mailbox.pending_promotions_.empty();
    }
    static int64_t RetryDue(const MasterService& m) {
        const auto& tracker = m.promotion_candidates_;
        std::lock_guard lock(tracker.mutex_);
        return tracker.order_.empty() ? INT64_MAX :
            tracker.order_.begin()->first.time_since_epoch().count();
    }
    static size_t Retry(MasterService& m) { return m.RunPromotionCandidateRetry(); }
    static void Discard(MasterService& m) {
        const auto now = std::chrono::system_clock::now();
        std::shared_lock lock(m.master_state_mutex_);
        m.VisitNamespaces([&](const TenantId&, metadata::Namespace& ns) {
            m.DiscardExpiredProcessingReplicas(ns, now);
        });
        m.ReleaseExpiredDiscardedReplicas(now);
    }
    static auto Candidates(const MasterService& m) { return m.promotion_candidates_.count_.load(); }
    static auto InFlight(const MasterService& m) { return m.promotion_in_flight_.load(); }
    static bool HasAllocation(const MasterService& m, const TenantId& tenant, const std::string& key) {
        MasterService::MetadataAccessorRO accessor(&m, tenant, key);
        return accessor.Exists() && accessor.GetState().promotion_task &&
               accessor.GetState().promotion_task->alloc_id != 0;
    }
    static constexpr int64_t period_ns = MasterService::kEvictionThreadSleepMs * 1000000;
    static bool UnderPressure(const MasterService& m) {
        return Usage(m).used_ratio() > m.eviction_high_watermark_ratio_ ||
               (m.need_mem_eviction_ && m.eviction_ratio_ > 0);
    }
    static void Round(MasterService& m) {
        const double used_ratio = Usage(m).used_ratio();
        const double eviction_ratio_ = m.eviction_ratio_;
        const double eviction_high_watermark_ratio_ = m.eviction_high_watermark_ratio_;
        auto BatchEvict = [&](double target, double lower) { m.BatchEvict(target, lower); };
        // Exact pressure-to-round calculation from the pinned EvictionThreadFunc.
#include "native_round.inc"
    }
};
}  // namespace mooncake::test

namespace mooncake {
// File writes are virtual. Grouping and selection execute in the wheel.
class ReplayBucketIndex {
    BucketStorageBackend backend_;
    int64_t generation_ = 0;
    static BucketBackendConfig config() {
        BucketBackendConfig cfg;
        cfg.eviction_policy = BucketEvictionPolicy::FIFO;
        cfg.flush_partial_buckets = true;
        return cfg;
    }

   public:
    ReplayBucketIndex() : backend_(FileStorageConfig{}, config()) {
        backend_.aligned_io_buffer_.reset();  // No direct I/O in the fixture.
    }
    auto group(const std::unordered_map<std::string, int64_t>& sizes) {
        std::vector<std::vector<std::string>> groups;
        auto status = backend_.AllocateOffloadingBuckets(sizes, groups);
        if (!status) throw std::runtime_error("native bucket grouping failed");
        return groups;
    }
    int64_t publish(const std::vector<std::string>& keys) {
        auto bucket = std::make_shared<BucketMetadata>();
        bucket->keys = keys;
        backend_.buckets_.emplace(++generation_, std::move(bucket));
        return generation_;
    }
    std::vector<std::string> oldest() {
        const auto it = backend_.SelectEvictionCandidate();
        if (it == backend_.buckets_.end()) return {};
        return it->second->keys;
    }
    void erase() {
        auto it = backend_.SelectEvictionCandidate();
        if (it == backend_.buckets_.end()) throw std::logic_error("missing disk candidate");
        backend_.buckets_.erase(it);
    }
};
}  // namespace mooncake

namespace {
using namespace mooncake;
using Peer = test::MasterServiceTestPeer;

template <class T>
T take(tl::expected<T, ErrorCode> value) {
    if (!value) throw std::runtime_error("Mooncake error " + std::to_string(int(value.error())));
    return std::move(*value);
}
void check(tl::expected<void, ErrorCode> value) {
    if (!value) throw std::runtime_error("Mooncake error " + std::to_string(int(value.error())));
}

// Preserve the original bytes for the master's hashing and tie breaking.
std::string decode(const std::string& hex) {
    if (hex.empty() || hex.size() % 2) throw std::invalid_argument("invalid key");
    std::string out;
    for (size_t i = 0; i < hex.size(); i += 2)
        out.push_back(static_cast<char>(std::stoul(hex.substr(i, 2), nullptr, 16)));
    return out;
}
std::string encode(const std::string& text) {
    constexpr char hex[] = "0123456789abcdef";
    std::string out;
    for (unsigned char c : text) {
        out += hex[c >> 4];
        out += hex[c & 15];
    }
    return out;
}

class Replay {
    MasterService master_;
    const TenantId tenant_ = TenantId::Default();
    std::vector<UUID> clients_;
    std::vector<std::string> segments_;
    std::vector<std::unique_ptr<ReplayBucketIndex>> disks_;
    const bool on_evict_;
    const bool promotion_;
    const int64_t discard_interval_;
    int64_t last_discard_ = 0;
    std::string promotion_config_;
    std::vector<bool> promotion_announced_;
    std::set<std::string> active_allocations_;
    RandomEngine promotion_rng_{0};
    std::string offload_config_;
    std::vector<bool> mailbox_announced_;
    std::set<std::string> resident_;  // Observation only, never passed to BatchEvict.
    int64_t next_tick_ = Peer::period_ns;
    static int mask(const GetReplicaListResponse& response) {
        int state = 0;
        for (const auto& r : response.replicas) {
            if (r.is_memory_replica()) state |= 1;
            if (r.is_local_disk_replica()) state |= 2;
        }
        return state;
    }
    int inspect(const std::string& key) {
        auto r = master_.GetReplicaListForAdmin(key, tenant_);
        if (!r && r.error() == ErrorCode::OBJECT_NOT_FOUND) return 0;
        return mask(take(std::move(r)));
    }
    void changes(int64_t tick) {
        for (auto it = resident_.begin(); it != resident_.end();) {
            const int state = inspect(*it);
            if (state & 1) {
                ++it;
                continue;
            }
            std::cout << "evicted " << tick << ' ' << encode(*it) << ' ' << state << '\n';
            it = resident_.erase(it);
        }
    }

    bool announce_promotions() {
        bool woke = false;
        for (size_t i = 0; i < clients_.size(); ++i) {
            if (!promotion_announced_[i] && Peer::HasPromotion(master_, clients_[i])) {
                promotion_announced_[i] = true;
                std::cout << "promotion_ready " << elapsed_ns.load() << ' ' << i << '\n';
                woke = true;
            }
        }
        return woke;
    }
    int segment_owner(const Replica::Descriptor& desc) const {
        const auto& endpoint = desc.get_memory_descriptor().buffer_descriptor.transport_endpoint_;
        auto it = std::find(segments_.begin(), segments_.end(), endpoint);
        if (it == segments_.end()) throw std::runtime_error("unknown allocation endpoint");
        return int(it - segments_.begin());
    }
   public:
    Replay(int clients, uint64_t capacity, int64_t quota, const MasterServiceConfig& cfg)
: master_(cfg), on_evict_(cfg.offload_on_evict), promotion_(cfg.promotion_on_hit),
          discard_interval_(cfg.put_start_release_timeout_sec * 1000000000LL + Peer::period_ns),
          promotion_announced_(clients, false), mailbox_announced_(clients, false) {
        Peer::TakeClockOwnership(master_);
        virtual_retry_clock = promotion_;
        std::ostringstream promo;
        promo << cfg.promotion_admission_threshold << ' ' << cfg.promotion_queue_limit
              << ' ' << cfg.promotion_max_per_heartbeat;
        promotion_config_ = promo.str();
        std::ostringstream policy;
        policy << cfg.enable_offload << ' ' << cfg.offload_on_evict << ' '
               << cfg.offload_force_evict << ' ' << cfg.promotion_on_hit << ' '
               << cfg.offloading_queue_limit << ' ' << cfg.offload_cap_ratio;
        offload_config_ = policy.str();
        // Each segment has its own address space and offset allocator. Segment
        // endpoints distinguish identical addresses on different virtual clients.
        for (int i = 0; i < clients; ++i) {
            UUID id{1, uint64_t(i + 1)};
            clients_.push_back(id);
            disks_.push_back(std::make_unique<ReplayBucketIndex>());
            segments_.push_back("replay-" + std::to_string(i));
            Segment segment{};
            segment.id = {2, uint64_t(i + 1)};
            segment.name = segment.te_endpoint = segments_.back();
            segment.base = 1ULL << 32;
            segment.size = capacity;
            check(master_.MountSegment(segment, id));
            check(master_.MountLocalDiskSegment(id, true));
            check(master_.ReportSsdCapacity(id, quota));
        }
        if (Peer::Usage(master_).capacity_bytes != clients * capacity)
            throw std::runtime_error("mounted capacity mismatch");
    }
    void advance(int64_t until, bool yield_for_heartbeat) {
        if (until < elapsed_ns || until > INT64_MAX - epoch_ns)
            throw std::invalid_argument("virtual time out of range");
        while (next_tick_ <= until) {
            const bool pressure = Peer::UnderPressure(master_);
            if (!pressure) {
                if (!promotion_) break;
                const auto due = std::min(Peer::RetryDue(master_), last_discard_ + discard_interval_);
                if (due > until) break;
                next_tick_ = std::max(next_tick_, ((due + Peer::period_ns - 1) / Peer::period_ns) * Peer::period_ns);
                if (next_tick_ > until) break;
            }
            elapsed_ns = next_tick_;
            if (pressure) {
                const auto before = Peer::Usage(master_).used_bytes;
                Peer::Round(master_);
                const auto after = Peer::Usage(master_).used_bytes;
                std::cout << "round " << next_tick_ << ' ' << before << ' ' << after << '\n';
                if (before != after) changes(next_tick_);
                last_discard_ = next_tick_;
            } else if (next_tick_ >= last_discard_ + discard_interval_) {
                if (Peer::InFlight(master_)) Peer::Discard(master_);
                last_discard_ = next_tick_;
            }
            if (promotion_ && (pressure || next_tick_ == last_discard_)) {
                for (auto it = active_allocations_.begin(); it != active_allocations_.end();) {
                    if (Peer::HasAllocation(master_, tenant_, *it)) { ++it; continue; }
                    std::cout << "promotion_expired " << next_tick_ << ' ' << encode(*it) << '\n';
                    it = active_allocations_.erase(it);
                }
            }
            bool wake = false;
            if (pressure && on_evict_) {
                for (size_t i = 0; i < clients_.size(); ++i) {
                    if (!mailbox_announced_[i] && Peer::HasOffload(master_, clients_[i])) {
                        std::cout << "offload_ready " << next_tick_ << ' ' << i << '\n';
                        mailbox_announced_[i] = true;
                        wake = true;
                    }
                }
            }
            if (promotion_ && Peer::RetryDue(master_) <= next_tick_ && Peer::Retry(master_))
                wake |= announce_promotions();
            next_tick_ += Peer::period_ns;
            if (wake && yield_for_heartbeat) return;
        }
        // With no pressure, an arbitrary number of empty ticks has no effect.
        next_tick_ = (until / Peer::period_ns + 1) * Peer::period_ns;
        elapsed_ns = until;
    }
    std::string dispatch(const std::string& op, std::istringstream& in) {
        std::ostringstream result;
        auto key = [&]() {
            std::string h;
            in >> h;
            return decode(h);
        };
        auto integer = [&]() {
            int64_t n;
            if (!(in >> n)) throw std::invalid_argument("missing integer");
            return n;
        };
        if (op == "put_start") {
            const auto writer = integer();
            const auto size = integer();
            const auto k = key();
            ReplicateConfig cfg;
            cfg.preferred_segments = {segments_.at(writer)};
            auto allocated = master_.PutStart(clients_.at(writer), k, tenant_, size, cfg);
            if (!allocated) return std::to_string(int(allocated.error()));
            if (allocated->size() != 1 || !allocated->front().is_memory_replica())
                throw std::runtime_error("unexpected allocation");
            result << 0 << ' ' << segment_owner(allocated->front());
        } else if (op == "put_end") {
            const auto writer = integer();
            const auto k = key();
            check(master_.PutEnd(clients_.at(writer), k, tenant_, ReplicaType::MEMORY));
            resident_.insert(k);
        } else if (op == "poll") {
            const auto owner = integer();
            auto tasks = take(master_.OffloadObjectHeartbeat(clients_.at(owner), true));
            mailbox_announced_.at(owner) = false;
            std::unordered_map<std::string, int64_t> sizes;
            std::unordered_map<std::string, std::string> users;
            sizes.reserve(tasks.size());
            for (const auto& task : tasks) {
                auto scoped = TenantId(task.tenant_id).MakeScopedKey(task.key);
                sizes.emplace(scoped, task.size);
                users.emplace(scoped, task.key);
            }
            for (const auto& bucket : disks_[owner]->group(sizes)) {
                if (bucket.empty()) continue;
                result << ' ';
                bool first = true;
                for (const auto& scoped : bucket) {
                    if (!first) result << ',';
                    result << encode(users.at(scoped));
                    first = false;
                    users.erase(scoped);
                }
            }
            // Native grouping skips some tasks, for example oversize values.
            // Explicitly NACK them just as FileStorage::OffloadObjects does.
            for (const auto& entry : users) result << " -" << encode(entry.second);
        } else if (op == "source") {
            std::vector<std::string> keys;
            std::string h;
            while (in >> h) keys.push_back(decode(h));
            for (auto& r : master_.BatchGetReplicaList(keys, tenant_))
                result << mask(take(std::move(r))) << ' ';
        } else if (op == "nack") {
            const auto owner = integer(), size = integer();
            const auto k = key();
            OffloadTaskItem task{.tenant_id = tenant_.value(), .key = k, .size = size};
            StorageObjectMetadata metadata{};
            metadata.data_size = -1;
            metadata.transport_endpoint = segments_.at(owner);
            check(master_.NotifyOffloadSuccess(clients_[owner], {task}, {metadata}));
            result << inspect(k);
        } else if (op == "publish") {
            const auto owner = integer();
            std::vector<OffloadTaskItem> tasks;
            std::vector<StorageObjectMetadata> metadata;
            std::vector<std::string> keys;
            int64_t size, offset = 0;
            while (in >> size) {
                auto k = key();
                keys.push_back(k);
                tasks.push_back({.tenant_id = tenant_.value(), .key = k, .size = size});
                metadata.push_back({0, offset, int64_t(k.size()), size, segments_.at(owner)});
                offset += size;
            }
            auto bucket_id = disks_[owner]->publish(keys);
            for (auto& m : metadata) m.bucket_id = bucket_id;
            check(master_.NotifyOffloadSuccess(clients_.at(owner), tasks, metadata));
            result << bucket_id;
        } else if (op == "exists") {
            std::vector<std::string> keys;
            std::string h;
            while (in >> h) keys.push_back(decode(h));
            for (auto value : master_.BatchExistKey(keys, tenant_)) result << int(take(value));
        } else if (op == "get") {
            // One connector subbatch at one virtual instant. Even duplicate keys
            // must execute the original lease-bearing lookup in input order.
            const auto before = promotion_ ? Peer::InFlight(master_) : 0;
            std::string h;
            while (in >> h) {
                auto r = take(master_.GetReplicaList(decode(h), tenant_));
                result << mask(r) << ' ' << r.lease_ttl_ms << ' ';
            }
            if (promotion_ && Peer::InFlight(master_) > before) announce_promotions();
        } else if (op == "promotion_poll") {
            const auto owner = integer();
            const auto tasks = take(master_.PromotionObjectHeartbeat(clients_.at(owner)));
            promotion_announced_.at(owner) = false;
            for (const auto& task : tasks) result << encode(task.key) << ' ' << task.size << ' ';
            if (!tasks.empty()) announce_promotions();
        } else if (op == "promotion_alloc") {
            const auto owner = integer(), size = integer();
            const auto k = key();
            // Use the wheel's normal random allocator, with a repeatable stream
            // for the new no-preference call alone. Ordinary PUTs keep their RNG.
            auto& engine = threadLocalRandomEngine();
            std::swap(engine, promotion_rng_);
            auto r = master_.PromotionAllocStart(clients_.at(owner), k, tenant_, size, {});
            std::swap(engine, promotion_rng_);
            if (!r) return std::to_string(int(r.error()));
            active_allocations_.insert(k);
            result << 0 << ' ' << segment_owner(r->memory_descriptor);
        } else if (op == "promotion_publish" || op == "promotion_fail") {
            const auto owner = integer();
            const auto k = key();
            auto r = op == "promotion_publish" ?
                master_.NotifyPromotionSuccess(clients_.at(owner), k, tenant_) :
                master_.NotifyPromotionFailure(clients_.at(owner), k, tenant_);
            active_allocations_.erase(k);
            if (r && op == "promotion_publish") resident_.insert(k);
            result << (r ? 0 : int(r.error()));
        } else if (op == "promotion_due") {
            const auto due = Peer::RetryDue(master_);
            result << (due == INT64_MAX ? -1 : std::max(next_tick_,
                ((due + Peer::period_ns - 1) / Peer::period_ns) * Peer::period_ns));
        } else if (op == "promotion_config") {
            return promotion_config_;
        } else if (op == "promotion_stats") {
            auto& s = MasterMetricManager::instance();
            result << Peer::InFlight(master_) << ' ' << Peer::Candidates(master_)
                   << ' ' << s.get_promotion_admitted() << ' ' << s.get_promotion_completed()
                   << ' ' << s.get_promotion_completed_bytes() << ' ' << s.get_promotion_failed()
                   << ' ' << s.get_promotion_expired() << ' ' << s.get_promotion_cancelled()
                   << ' ' << s.get_promotion_rejected_frequency() << ' ' << s.get_promotion_rejected_watermark()
                   << ' ' << s.get_promotion_rejected_cap() << ' ' << s.get_promotion_candidate_admitted()
                   << ' ' << s.get_promotion_candidate_expired_evaluated() << ' ' << s.get_promotion_candidate_expired_unevaluated();
        } else if (op == "inspect") {
            result << inspect(key());
        } else if (op == "disk_candidate") {
            for (const auto& k : disks_.at(integer())->oldest()) result << encode(k) << ' ';
        } else if (op == "remove_disk") {
            const auto owner = integer();
            auto keys = disks_.at(owner)->oldest();
            for (const auto& k : keys) {
                check(
                    master_.EvictDiskReplica(clients_[owner], k, tenant_, ReplicaType::LOCAL_DISK));
                result << encode(k) << ':' << inspect(k) << ' ';
            }
            disks_[owner]->erase();
        } else if (op == "clear_memory") {
            const auto writer = integer(), owner = integer();
            const auto k = key();
            if (take(master_.BatchReplicaClear({k}, clients_.at(writer), segments_.at(owner)))
                    .size() != 1)
                throw std::runtime_error("controlled memory clear refused");
            resident_.erase(k);
            result << inspect(k);
        } else if (op == "usage") {
            auto usage = Peer::Usage(master_);
            result << usage.used_bytes << ' ' << usage.capacity_bytes << ' ' << Peer::period_ns;
        } else if (op == "offload_config") {
            return offload_config_;
        } else if (op == "advance_work") {
            result << elapsed_ns.load();
        } else if (op != "advance") {
            throw std::invalid_argument("unknown replay operation");
        }
        return result.str();
    }
};
}  // namespace

int main(int argc, char** argv) try {
    if (argc != 7 && argc != 8 && argc != 10)
        throw std::invalid_argument("expected clients segment quota lease_ms high_watermark ratio [on_evict [promotion threshold]]");
    mooncake::MasterServiceConfig cfg;
    cfg.default_kv_lease_ttl = std::stoull(argv[4]);
    cfg.eviction_high_watermark_ratio = std::stod(argv[5]);
    cfg.eviction_ratio = std::stod(argv[6]);
    cfg.enable_offload = true;
    cfg.offload_on_evict = argc >= 8 && std::stoi(argv[7]) == 1;
    if (argc == 10) {
        cfg.promotion_on_hit = std::stoi(argv[8]) == 1;
        const int threshold = std::stoi(argv[9]);
        if (threshold < 1 || threshold > 255) throw std::invalid_argument("promotion threshold");
        cfg.promotion_admission_threshold = threshold;
    }
    cfg.memory_allocator = mooncake::BufferAllocatorType::OFFSET;
    Replay replay(std::stoi(argv[1]), std::stoull(argv[2]), std::stoll(argv[3]), cfg);
    std::cout << "ready 1\n" << std::flush;
    std::string line;
    while (std::getline(std::cin, line)) {
        std::istringstream in(line);
        std::string op;
        int64_t at;
        if (!(in >> op >> at)) throw std::invalid_argument("missing operation or time");
        if (op == "close") break;
        replay.advance(at, op == "advance_work");
        auto result = replay.dispatch(op, in);
        std::cout << "ok " << result << '\n' << std::flush;
    }
    return 0;
} catch (const std::exception& e) {
    std::cerr << "object replay master: " << e.what() << '\n';
    return 1;
}
