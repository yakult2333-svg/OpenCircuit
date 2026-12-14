import Foundation
import Security
import CryptoKit
import Combine
import OpenCircuitKit

// GatewayHealthUpload — upload already-persisted ring data to the user's own gateway
// health-server (小 G 健康同步), in the schema-1 batch format the server validates.
//
// READ-ONLY over the SwiftData store, exactly like ExportBuilder: no BLE, no HealthKit,
// no writes to any local table. The uploader reads what the ordinary sync has ALREADY
// committed, so an upload failure can never block or corrupt a ring sync — the next
// trigger simply retries.
//
// WATERMARKS ARE OUR OWN, NOT THE EXPORT'S. The file-export watermark means "a file was
// assembled", not "the server confirmed". Three independent cursors live in UserDefaults:
//   • sampleCursor — the latest `StoredSample.start` the server has CONFIRMED (a full
//     round of batches returned 200). The next round re-reads from cursor − 72 h; the
//     client skips only confirmed IDs. Lost acknowledgements replay against server dedup.
//   • daytimeCursor — newest confirmed daytime temperature (60 s overlap).
//   • sleepCursor records checked progress only. Per-night receipts decide what
//     needs sending. Only a change to the wire content creates a new revision.
// Cursors advance ONLY after every batch of the round succeeded (200). Any failure —
// offline, timeout, 5xx, 409 — leaves them untouched for the next trigger.
//
// SAMPLE IDENTITY (server dedups and conflict-checks by id):
//   • Raw samples: `oc1:<metric>:<deviceID>:<epochMs>:<sha256-16>` where the hash covers
//     kind/start/value/device. Re-assembling the SAME stored row yields the SAME id
//     (idempotent retry); two different rows can never collide into a 409.
//   • Sleep rows: `oc1:sleep:<metric>:<nightStamp>:r<revisionEpoch>[:s<idx>].ep-<nightStamp>`.
//     The `.ep-` suffix names the sleep episode (the wake-day bucket). Revisions of one
//     night share the episode, so the server raises at most ONE sleep_detected and ONE
//     wake_detected event per night no matter how often the row is rewritten.
//
// FIRST-RUN SCOPE. The first round (no cursor yet) reads only the last 3 days of raw
// samples and the last 7 nights, so enabling the feature never produces a month-long
// upload burst; steady-state rounds read cursor − 72 h / the last 30 days respectively.
//
// STEPS come from StoredDaily (the per-day running total), NOT StoredStepSample (interval
// deltas): each upload emits one cumulative day-snapshot per stored day, timestamped at
// assembly time. The ID carries the day. Preserve evidence of decreases and never
// sum snapshots. Resting HR has no stored column and stays out of v1.
//
// The token lives in the iOS Keychain, never in source, UserDefaults, logs or exports.
// UI state shows sync time / counts / error category only — never health values.

// Only metadata travels across launches. Never keep a second copy of the health rows.
// One active destination/paired ring at a time. Retain the sequence number when switching
// so a quick switch back cannot re-use an ID for different content.
struct GatewaySleepLedger: Codable, Equatable {
    struct Receipt: Codable, Equatable {
        let digest: String
        let revision: Int
        var confirmed: Bool
    }
    static let key = "ghu.sleepReceipts.v1"
    let scope: String
    let started: Date
    var sequence = 0
    var nights: [String: Receipt] = [:]

    static func load(from defaults: UserDefaults) -> Self? {
        guard let data = defaults.data(forKey: key) else { return nil }
        return try? JSONDecoder().decode(Self.self, from: data)
    }

    static func reset(in defaults: UserDefaults = .standard) {
        GatewayReadingReceipts.reset(in: defaults)
        defaults.removeObject(forKey: key)
        defaults.removeObject(forKey: "ghu.sleepCursor")
    }

    func save(to defaults: UserDefaults) throws {
        defaults.set(try JSONEncoder().encode(self), forKey: Self.key)
    }

    // Reserve an ID before I/O. A timeout may mean the server accepted the entire
    // night. Retry that ID, even after a restart or a new local updatedAt.
    mutating func reserve(_ day: String, digest: String, epoch: Int, replay: Bool) -> Int? {
        if let old = nights[day], old.digest == digest {
            return old.confirmed && !replay ? nil : old.revision
        }
        sequence = max(sequence + 1, epoch + 1)
        nights[day] = Receipt(digest: digest, revision: sequence, confirmed: false)
        return sequence
    }

    mutating func confirm(_ days: [String]) {
        for day in days { nights[day]?.confirmed = true }
    }
}

@MainActor
final class GatewayHealthUpload: ObservableObject {
    static let shared = GatewayHealthUpload()

    // MARK: - Configuration (UserDefaults; the token is NOT here)

    private enum Keys {
        static let enabled = "ghu.enabled"
        static let endpoint = "ghu.endpoint"
        static let sampleCursor = "ghu.sampleCursor"   // epoch seconds, 0 = never confirmed
        static let daytimeCursor = "ghu.daytimeTemperatureCursor"
        static let sleepCursor = "ghu.sleepCursor"     // epoch seconds, 0 = never confirmed
        static let lastSuccess = "ghu.lastSuccessAt"   // epoch seconds, 0 = never
        static let lastError = "ghu.lastError"
    }
    static let defaultEndpoint = "https://reverie.snatsu.site/health/ingest"

    private let defaults: UserDefaults
    private let readToken: @MainActor () -> String?
    private let activeRing: @MainActor () -> String?
    private let openStore: @MainActor () throws -> LocalStore
    private let clock: () -> Date
    private let send: @MainActor (URLRequest) async throws -> (Data, URLResponse)

    init(defaults: UserDefaults = .standard,
         readToken: @escaping @MainActor () -> String? = { KeychainToken.read() },
         activeRing: @escaping @MainActor () -> String? = { RingScanner.persistedActiveRingID },
         openStore: @escaping @MainActor () throws -> LocalStore = { try OpenCircuitApp.backgroundStore() },
         clock: @escaping () -> Date = { Date() },
         send: @escaping @MainActor (URLRequest) async throws -> (Data, URLResponse) = {
             try await URLSession.shared.data(for: $0)
         }) {
        self.defaults = defaults
        self.readToken = readToken
        self.activeRing = activeRing
        self.openStore = openStore
        self.clock = clock
        self.send = send
    }
    var isEnabled: Bool { defaults.bool(forKey: Keys.enabled) }
    var endpointString: String {
        let raw = defaults.string(forKey: Keys.endpoint) ?? Self.defaultEndpoint
        return raw.isEmpty ? Self.defaultEndpoint : raw
    }

    // MARK: - UI-visible state (metadata only, never health values)

    @Published private(set) var isSyncing = false
    @Published private(set) var lastError: String? = nil
    @Published private(set) var lastSuccessAt: Date? = nil
    @Published private(set) var lastRoundCount = 0
    @Published private(set) var stepWarning: String?

    func refreshPublishedState() {
        let ts = defaults.double(forKey: Keys.lastSuccess)
        lastSuccessAt = ts > 0 ? Date(timeIntervalSince1970: ts) : nil
        lastError = defaults.string(forKey: Keys.lastError)
    }

    // MARK: - Schema-1 payload types

    private enum Value: Encodable {
        case number(Double)
        case text(String)
        func encode(to encoder: Encoder) throws {
            var c = encoder.singleValueContainer()
            switch self {
            case .number(let n): try c.encode(n)
            case .text(let s): try c.encode(s)
            }
        }
    }

    private struct UploadSample: Encodable {
        let id: String
        let timestamp: String
        let metric: String
        let value: Value
        let unit: String
        let source: String
        let kind: String
    }

    private struct Batch: Encodable {
        let schema = 1
        let device = "iphone"
        let samples: [UploadSample]
    }

    private struct Acknowledgement: Decodable {
        let received: Int
        let inserted: Int
        let duplicates: Int

        func covers(_ count: Int) -> Bool {
            received == count && (0...count).contains(inserted) && duplicates == count - inserted
        }
    }

    private enum UploadError: LocalizedError {
        case badEndpoint
        case http(Int)
        case conflict
        case scopeChanged, sleepTooLarge
        case notJSON
        var errorDescription: String? {
            switch self {
            case .badEndpoint: return "invalid_endpoint"
            case .http(let code): return "http_\(code)"
            case .conflict: return "id_conflict"
            case .scopeChanged: return "sleep_scope_changed"
            case .sleepTooLarge: return "sleep_revision_too_large"
            case .notJSON: return "bad_response"
            }
        }
    }

    // MARK: - Time / id helpers

    private static let iso: ISO8601DateFormatter = {
        let f = ISO8601DateFormatter()
        f.formatOptions = [.withInternetDateTime, .withFractionalSeconds]
        return f
    }()

    private static func stamp(_ date: Date) -> String { iso.string(from: date) }

    private static func nightStamp(_ night: Date) -> String {
        let f = DateFormatter()
        f.dateFormat = "yyyyMMdd"
        f.locale = Locale(identifier: "en_US_POSIX")
        return f.string(from: night)
    }

    private static func shortHash(_ text: String) -> String {
        let digest = SHA256.hash(data: Data(text.utf8))
        return digest.prefix(8).map { String(format: "%02x", $0) }.joined()
    }

    private static func isReal(_ date: Date) -> Bool {
        date > Date.distantPast && date < Date.distantFuture
    }

    // MARK: - Collection (READ-ONLY over LocalStore)

    private static let metricMap: [MetricKind: (metric: String, unit: String)] = [
        .heartRate: ("heart_rate", "bpm"),
        .hrvSDNN: ("hrv_rmssd", "ms"),   // the stored HRV column holds RMSSD (see ExportBuilder)
        .spo2: ("spo2", "%"),
        .respiratoryRate: ("respiratory_rate", "breaths/min"),
        .temperature: ("skin_temperature", "°C"),
    ]

    private func collectSamples(store: LocalStore, now: Date, fullScan: Bool = false) throws -> (rows: [UploadSample], maxStart: Date?) {
        let cursorEpoch = defaults.double(forKey: Keys.sampleCursor)
        // 72h 重叠：戒指一次 drain 可能把积压多天的数据落库，只有 6h 重叠会漏掉
        // 补传样本；手动「立即同步」做 7 天全扫兜底。服务器幂等吸收全部重复。
        let from = fullScan
            ? now.addingTimeInterval(-7 * 24 * 3600)
            : cursorEpoch > 0
                ? Date(timeIntervalSince1970: cursorEpoch).addingTimeInterval(-72 * 3600)
                : now.addingTimeInterval(-3 * 24 * 3600)
        var rows: [UploadSample] = []
        var maxStart: Date? = nil
        for (kind, map) in Self.metricMap {
            // 取 StoredSample 行（带 kindRaw / deviceID），与 store.samples(kind:from:to:) 同一查询
            let stored = try store.context.fetch(LocalStore.samplesDescriptor(kind: kind, from: from, to: now))
            for s in stored {
                guard s.value > 0, s.value.isFinite else { continue }   // no placeholder zeros
                let epochMs = Int64(s.start.timeIntervalSince1970 * 1000)
                let hash = Self.shortHash("\(s.kindRaw)|\(Self.stamp(s.start))|\(s.value)|\(s.deviceID)")
                rows.append(UploadSample(
                    id: "oc1:\(map.metric):\(s.deviceID):\(epochMs):\(hash)",
                    timestamp: Self.stamp(s.start),
                    metric: map.metric,
                    value: .number(s.value),
                    unit: map.unit,
                    source: "opencircuit",
                    kind: "measured"))
                if maxStart == nil || s.start > maxStart! { maxStart = s.start }
            }
        }
        // Daily step totals as cumulative snapshots (never summed downstream).
        let dailyFrom = cursorEpoch > 0
            ? Date(timeIntervalSince1970: cursorEpoch).addingTimeInterval(-24 * 3600)
            : now.addingTimeInterval(-3 * 24 * 3600)
        guard let ring = activeRing(), UUID(uuidString: ring) != nil else {
            stepWarning = "无法确认当前戒指，本轮跳过步数。"
            return (rows, maxStart)
        }
        let scope = Self.shortHash(endpointString + "|" + ring.lowercased())
        let today = Calendar.current.startOfDay(for: now)
        let window = Calendar.current.date(byAdding: .day, value: -6, to: today) ?? today
        let lower = fullScan ? window : max(window, dailyFrom)
        let days: [StoredDaily]
        do { days = try store.dailies(from: lower, to: now) } catch {
            stepWarning = "本机步数暂时不可读，已跳过步数，将在下一轮重试。"
            return (rows, maxStart)
        }
        // A day that vanished entirely cannot be found by iterating live rows.
        let firstFullDay = Calendar.current.startOfDay(for: lower)
        let firstStamp = Self.nightStamp(firstFullDay == lower ? firstFullDay :
            (Calendar.current.date(byAdding: .day, value: 1, to: firstFullDay) ?? today))
        let todayStamp = Self.nightStamp(today)
        let plan: (send: [(String, Int)], flagged: [String])
        do {
            plan = try GatewayStepGuard.prepare(days.map { (Self.nightStamp($0.day), $0.steps) },
                window: Self.nightStamp(window), first: firstStamp, today: todayStamp,
                load: { try GatewayStepGuard.load(scope) },
                save: { try $0.save(scope) })
        } catch {
            stepWarning = "无法读写步数保护记录，本轮跳过步数。"
            return (rows, maxStart)
        }
        for (dayStamp, count) in plan.send {
            let epochMs = Int64(now.timeIntervalSince1970 * 1000)
            rows.append(UploadSample(
                id: "oc1:steps:\(dayStamp):\(epochMs)",
                timestamp: Self.stamp(now),
                metric: "steps",
                value: .number(Double(count)),
                unit: "count",
                source: "opencircuit",
                kind: "derived"))
        }
        stepWarning = plan.flagged.isEmpty ? nil : "步数减少或缺失，已暂停上传这些日期的步数（\(plan.flagged.joined(separator: "、"))）。请核对历史数据。"
        return (rows, maxStart)
    }

    // Daytime readings live in a separate table and never advance the ring history cursor.
    // A short overlap covers writes at the boundary. Stable IDs make retries idempotent.
    private func collectDaytime(store: LocalStore, now: Date, manual: Bool, cold: Bool) throws
        -> (rows: [UploadSample], newest: Date?) {
        let cursor = defaults.double(forKey: Keys.daytimeCursor)
        let initial = now.addingTimeInterval(-3 * 86400)
        let start = cursor > 0 ? Date(timeIntervalSince1970: cursor - 60) : initial
        // A different destination must not inherit only the tail of the old one's day.
        let from = manual ? now.addingTimeInterval(-7 * 86400) : (cold ? min(initial, start) : start)
        var rows: [UploadSample] = []
        var newest: Date?
        for reading in try store.daytimeTemperatures(from: from, to: now) {
            guard reading.celsius.isFinite, reading.celsius > 0 else { continue }
            let stamp = Self.stamp(reading.time)
            let epochMs = Int64(reading.time.timeIntervalSince1970 * 1000)
            let hash = Self.shortHash("day|\(stamp)|\(reading.celsius)")
            rows.append(UploadSample(
                id: "oc1:skin_temperature_day:\(epochMs):\(hash)",
                timestamp: stamp, metric: "skin_temperature_day", value: .number(reading.celsius),
                unit: "°C", source: "opencircuit", kind: "measured"))
            newest = max(newest ?? reading.time, reading.time)
        }
        return (rows, newest)
    }

    private static let stageMap: [SleepStage: String] = [
        .awake: "awake",
        .asleepCore: "light",
        .asleepDeep: "deep",
        .asleepREM: "rem",
        // .inBed is time-in-bed, not a sleep stage — deliberately not uploaded.
    ]

    private struct SleepGroup {
        let day: String
        let rows: [UploadSample]
    }

    private func sleepScope(_ endpoint: String) -> String {
        Self.shortHash(endpoint + "|" + (activeRing() ?? "iphone"))
    }

    private func collectSleep(store: LocalStore, now: Date, manual: Bool, ledger: inout GatewaySleepLedger)
        throws -> (groups: [SleepGroup], maxUpdated: Date?, oversized: Bool) {
        // Scan by night, not a single cross-night high-water mark. Late corrections
        // (even with an unchanged timestamp) and previously incomplete nights can recover.
        let from = now.addingTimeInterval(-30 * 86400)
        let firstWeek = ledger.started.addingTimeInterval(-7 * 86400)
        let manualFrom = now.addingTimeInterval(-7 * 86400)
        let nights = try store.sleepSummaries(from: from, to: now.addingTimeInterval(86400))
        let encoder = JSONEncoder()
        encoder.outputFormatting = [.sortedKeys]
        var groups: [SleepGroup] = []
        var maxUpdated: Date?
        var oversized = false
        var retained: Set<String> = []
        for night in nights {
            let stamp = Self.nightStamp(night.night)
            retained.insert(stamp)
            let updated = Self.isReal(night.updatedAt) ? night.updatedAt : Date(timeIntervalSince1970: 0)
            let replay = manual && night.night >= manualFrom
            guard replay || night.night >= firstWeek || updated >= ledger.started || ledger.nights[stamp] != nil else { continue }
            let onset = Self.isReal(night.sleepOnset) ? night.sleepOnset : night.inBedStart
            let wake = Self.isReal(night.sleepWake) ? night.sleepWake : night.inBedEnd
            guard Self.isReal(onset), Self.isReal(wake), wake > onset else { continue }

            // The provisional id carries only the stable ordinal. No version, local
            // timestamp or random UUID enters the content digest.
            var rows: [UploadSample] = []
            func row(_ metric: String, _ at: Date, _ value: Value, _ unit: String, suffix: String = "") -> UploadSample {
                UploadSample(id: suffix, timestamp: Self.stamp(at), metric: metric,
                             value: value, unit: unit, source: "opencircuit", kind: "derived")
            }
            rows.append(row("sleep_start", onset, .text(Self.stamp(onset)), "ISO-8601"))
            rows.append(row("sleep_end", wake, .text(Self.stamp(wake)), "ISO-8601"))
            rows.append(row("sleep_duration", wake, .number(Double(night.asleepMin)), "min"))
            // Stage minutes ride as their own metrics so the health page can show the
            // deep/REM/light/awake breakdown without re-deriving it from segment starts.
            rows.append(row("sleep_deep_minutes", wake, .number(Double(night.deepMin)), "min"))
            rows.append(row("sleep_rem_minutes", wake, .number(Double(night.remMin)), "min"))
            rows.append(row("sleep_light_minutes", wake, .number(Double(night.lightMin)), "min"))
            rows.append(row("sleep_awake_minutes", wake, .number(Double(night.awakeMin)), "min"))
            if night.sleepScore > 0 {
                rows.append(row("sleep_score", wake, .number(Double(night.sleepScore)), "score"))
            }
            let stages = SleepHypnogramCodec.decode(night.hypnogramData).compactMap { segment -> (Date, String)? in
                guard let stage = Self.stageMap[segment.stage] else { return nil }
                return (segment.start, stage)
            }.sorted { a, b in a.0 == b.0 ? a.1 < b.1 : a.0 < b.0 }
            for (idx, segment) in stages.enumerated() {
                rows.append(row("sleep_stage", segment.0, .text(segment.1), "stage", suffix: ":s\(idx)"))
            }
            let bytes = try encoder.encode(rows)
            let digest = SHA256.hash(data: bytes).map { String(format: "%02x", $0) }.joined()
            maxUpdated = max(maxUpdated ?? updated, updated)
            let epoch = Int(max(now, updated).timeIntervalSince1970)
            guard let rev = ledger.reserve(stamp, digest: digest, epoch: epoch, replay: replay) else { continue }
            let version = rows.map { item in
                UploadSample(id: "oc1:sleep:\(item.metric):\(stamp):r\(rev)\(item.id).ep-\(stamp)",
                             timestamp: item.timestamp, metric: item.metric, value: item.value,
                             unit: item.unit, source: item.source, kind: item.kind)
            }
            // The server commits one HTTP batch atomically. Never split a revision
            // across requests or send half a night when a single revision is too large.
            guard version.count <= 1000, try encoder.encode(Batch(samples: version)).count <= 900 * 1024 else {
                oversized = true
                continue
            }
            groups.append(SleepGroup(day: stamp, rows: version))
        }
        ledger.nights = ledger.nights.filter { retained.contains($0.key) }
        return (groups, maxUpdated, oversized)
    }

    // MARK: - Batching (≤1000 samples AND ≤900 KiB per request, time-ascending)

    private func makeBatches(_ rows: [UploadSample]) throws -> [[UploadSample]] {
        let encoder = JSONEncoder()
        let sorted = rows.sorted { $0.timestamp < $1.timestamp }
        var batches: [[UploadSample]] = []
        var current: [UploadSample] = []
        let envelope = try encoder.encode(Batch(samples: [])).count
        var bytes = envelope
        for row in sorted {
            let size = try encoder.encode(row).count + 1
            if current.count >= 1000 || bytes + size > 900 * 1024 {
                batches.append(current)
                current = []
                bytes = envelope
            }
            current.append(row)
            bytes += size
        }
        if !current.isEmpty { batches.append(current) }
        return batches
    }

    // MARK: - Post one batch; throws on ANY non-200 so cursors stay put

    private func post(_ rows: [UploadSample], token: String, endpoint: String) async throws {
        guard endpointString == endpoint, let url = URL(string: endpoint) else { throw UploadError.badEndpoint }
        var request = URLRequest(url: url)
        request.httpMethod = "POST"
        request.timeoutInterval = 30
        request.setValue("application/json", forHTTPHeaderField: "Content-Type")
        request.setValue("Bearer \(token)", forHTTPHeaderField: "Authorization")
        request.httpBody = try JSONEncoder().encode(Batch(samples: rows))
        let (body, response) = try await send(request)
        guard let http = response as? HTTPURLResponse else { throw UploadError.notJSON }
        switch http.statusCode {
        case 200:
            guard let ack = try? JSONDecoder().decode(Acknowledgement.self, from: body),
                  ack.covers(rows.count) else { throw UploadError.notJSON }
        case 409: throw UploadError.conflict
        default: throw UploadError.http(http.statusCode)
        }
    }

    // MARK: - Synchronize

    /// One full round: collect → batch → post → advance cursors ONLY on full success.
    /// Safe to call from any trigger; concurrent rounds collapse onto `isSyncing`.
    /// `manual: true` does a 7-day full scan (catch-up after long gaps or a fresh pairing).
    func synchronize(manual: Bool = false, daytimeOnly: Bool = false, queuedAt: Date? = nil) async {
        guard isEnabled, !isSyncing else { return }
        // One bounded breadcrumb per regular round. Never log values, endpoint,
        // identifiers, token or server error text. No extra network operation.
        let started = Date()
        var result = "failed"
        defer {
            if !daytimeOnly || manual {
                let wait = max(0, Int(started.timeIntervalSince(queuedAt ?? started)))
                let elapsed = max(0, Int(Date().timeIntervalSince(started) * 1000))
                ObservabilityStore(defaults).recordMetricEvent(source: "gateway-round",
                    detail: "manual=\(manual) waitSec=\(wait) runMs=\(elapsed) result=\(result)")
            }
        }
        guard let token = readToken(), !token.isEmpty else {
            result = "token_missing"
            defaults.set("token_missing", forKey: Keys.lastError)
            refreshPublishedState()
            return
        }
        guard let store = try? openStore() else {
            result = "store_unavailable"
            defaults.set("store_unavailable", forKey: Keys.lastError)
            refreshPublishedState()
            return
        }
        isSyncing = true
        defer {
            isSyncing = false
            if syncAfterCurrent {
                syncAfterCurrent = false
                syncSoon(delay: 0, daytimeOnly: !needsFullSync)
            }
        }
        do {
            let now = clock()
            let endpoint = endpointString
            let scope = sleepScope(endpoint)
            let full = !daytimeOnly || manual
            var dayReceipts = GatewayReadingReceipts(.daytime, scope: scope, now: now, defaults: defaults)
            let daytime = try collectDaytime(store: store, now: now, manual: manual, cold: dayReceipts.cold)
            let dayCut = Self.stamp((daytime.newest ?? now).addingTimeInterval(-60))
            var rows = daytime.rows.filter {
                dayReceipts.needsUpload(id: $0.id, manual: manual, retain: $0.timestamp >= dayCut)
            }
            var readingReceipts: GatewayReadingReceipts?
            var maxStart: Date?
            var maxUpdated: Date?
            var sleepGroups: [SleepGroup] = []
            var reserved: GatewaySleepLedger?
            var oversized = false
            if full {
                let samples = try collectSamples(store: store, now: now, fullScan: manual)
                var receipts = GatewayReadingReceipts(.readings, scope: scope, now: now, defaults: defaults)
                let cut = Self.stamp((samples.maxStart ?? now).addingTimeInterval(-GatewayReadingReceipts.lifetime))
                rows += samples.rows.filter {
                    // Never suppress cumulative step snapshots or sleep revisions.
                    $0.kind != "measured" || receipts.needsUpload(id: $0.id, manual: manual,
                                                                  retain: $0.timestamp >= cut)
                }
                readingReceipts = receipts
                maxStart = samples.maxStart
                let old = GatewaySleepLedger.load(from: defaults)
                var ledger = old.flatMap { $0.scope == scope ? $0 : nil }
                    ?? GatewaySleepLedger(scope: scope, started: now, sequence: old?.sequence ?? 0)
                let sleep = try collectSleep(store: store, now: now, manual: manual, ledger: &ledger)
                sleepGroups = sleep.groups
                maxUpdated = sleep.maxUpdated
                oversized = sleep.oversized
                if ledger != old { try ledger.save(to: defaults) }
                reserved = ledger
            }
            lastRoundCount = rows.count + sleepGroups.reduce(0) { $0 + $1.rows.count }
            // Regular batches retain their original order. Each sleep group has its
            // own transaction, so an unrelated retry cannot strand a partial night.
            for batch in try makeBatches(rows) {
                guard scope == sleepScope(endpoint) else { throw UploadError.scopeChanged }
                try await post(batch, token: token, endpoint: endpoint)
            }
            for group in sleepGroups {
                guard scope == sleepScope(endpoint) else { throw UploadError.scopeChanged }
                do {
                    try await post(group.rows, token: token, endpoint: endpoint)
                } catch UploadError.conflict {
                    // A prior installation may own this revision. The server rolled
                    // the request back. Allocate a higher revision on the next sync.
                    if var ledger = reserved, GatewaySleepLedger.load(from: defaults) == ledger {
                        ledger.nights.removeValue(forKey: group.day)
                        try ledger.save(to: defaults)
                    }
                    throw UploadError.conflict
                }
            }
            guard endpointString == endpoint else { throw UploadError.badEndpoint }
            guard scope == sleepScope(endpoint), readToken() == token else { throw UploadError.scopeChanged }
            if var ledger = reserved {
                guard ledger.scope == sleepScope(endpoint), GatewaySleepLedger.load(from: defaults) == ledger
                    else { throw UploadError.scopeChanged }
                if !sleepGroups.isEmpty {
                    ledger.confirm(sleepGroups.map(\.day))
                    try ledger.save(to: defaults)
                }
            }
            // Every posted batch was acknowledged. An unsent oversized sleep
            // revision stays pending independently, as before.
            dayReceipts.confirm()
            readingReceipts?.confirm()
            if let newest = daytime.newest {
                let previous = defaults.double(forKey: Keys.daytimeCursor)
                defaults.set(max(previous, newest.timeIntervalSince1970), forKey: Keys.daytimeCursor)
            }
            if let maxStart {
                defaults.set(max(defaults.double(forKey: Keys.sampleCursor), maxStart.timeIntervalSince1970),
                             forKey: Keys.sampleCursor)
            }
            if oversized { throw UploadError.sleepTooLarge }
            if let maxUpdated {
                defaults.set(max(defaults.double(forKey: Keys.sleepCursor), maxUpdated.timeIntervalSince1970),
                             forKey: Keys.sleepCursor)
            }
            defaults.set(Date().timeIntervalSince1970, forKey: Keys.lastSuccess)
            defaults.removeObject(forKey: Keys.lastError)
            result = lastRoundCount == 0 ? "nothing_due" : "acknowledged"
        } catch {
            defaults.set(error.localizedDescription, forKey: Keys.lastError)
        }
        refreshPublishedState()
    }

    /// Coalescing trigger for sync seams (post-persist, foreground). Waits a few seconds so
    /// a drain that persists samples then sleep produces ONE round, not two.
    private var triggerTask: Task<Void, Never>?
    private var scheduledAt: Date?
    private var queuedAt: Date?
    private var syncAfterCurrent = false
    // A live/regular trigger upgrades a queued daytime-only upload, never the reverse.
    private var needsFullSync = false
    func syncSoon(delay: TimeInterval = 10, daytimeOnly: Bool = false) {
        guard isEnabled else { return }
        if queuedAt == nil { queuedAt = Date() }
        if !daytimeOnly { needsFullSync = true }
        guard !syncAfterCurrent else { return }
        // Keep the earliest deadline so a live heart-rate save never waits behind daytime batching.
        let target = Date().addingTimeInterval(delay)
        if let scheduledAt, scheduledAt <= target { return }
        triggerTask?.cancel()
        scheduledAt = target
        triggerTask = Task { @MainActor in
            try? await Task.sleep(nanoseconds: UInt64(delay * 1_000_000_000))
            guard !Task.isCancelled else { return }
            triggerTask = nil
            scheduledAt = nil
            // The in-flight round already took its snapshot. Coalesce late writes into one fresh read.
            if isSyncing {
                syncAfterCurrent = true
                return
            }
            let onlyDay = !needsFullSync
            needsFullSync = false
            let queued = queuedAt
            queuedAt = nil
            await synchronize(daytimeOnly: onlyDay, queuedAt: queued)
        }
    }
}

// MARK: - Keychain (token only; never logged, never exported)

enum KeychainToken {
    private static let service = "OpenCircuit.GatewayHealth"
    private static let account = "ingestToken"

    static func read() -> String? {
        let query: [String: Any] = [
            kSecClass as String: kSecClassGenericPassword,
            kSecAttrService as String: service,
            kSecAttrAccount as String: account,
            kSecReturnData as String: true,
            kSecMatchLimit as String: kSecMatchLimitOne,
        ]
        var item: CFTypeRef?
        guard SecItemCopyMatching(query as CFDictionary, &item) == errSecSuccess,
              let data = item as? Data else { return nil }
        return String(data: data, encoding: .utf8)
    }

    @discardableResult
    static func save(_ token: String) -> Bool {
        // Credentials can change without the URL changing. A replay on the
        // next round is also safe if the keychain update itself fails.
        GatewayReadingReceipts.reset(in: .standard)
        let base: [String: Any] = [
            kSecClass as String: kSecClassGenericPassword,
            kSecAttrService as String: service,
            kSecAttrAccount as String: account,
        ]
        let trimmed = token.trimmingCharacters(in: .whitespacesAndNewlines)
        if trimmed.isEmpty {
            let status = SecItemDelete(base as CFDictionary)
            return status == errSecSuccess || status == errSecItemNotFound
        }
        let data = Data(trimmed.utf8)
        if read() != nil {
            return SecItemUpdate(base as CFDictionary,
                                 [kSecValueData as String: data] as CFDictionary) == errSecSuccess
        }
        var add = base
        add[kSecValueData as String] = data
        add[kSecAttrAccessible as String] = kSecAttrAccessibleAfterFirstUnlock
        return SecItemAdd(add as CFDictionary, nil) == errSecSuccess
    }

    static var hasToken: Bool { !(read() ?? "").isEmpty }
}
