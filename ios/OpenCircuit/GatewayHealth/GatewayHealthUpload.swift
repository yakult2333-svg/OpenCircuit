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
//     server's idempotency absorbs the overlap, so a crash between batches never loses
//     samples and never duplicates rows.
//   • daytimeCursor — newest confirmed daytime temperature (60 s overlap).
//   • sleepCursor — the latest `StoredSleepSummary.updatedAt` confirmed the same way.
//     Nights are re-offered whenever they are REVISED (the ring hands the rest off hours
//     later, and manual edits rewrite the row), each revision under a new sample id.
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
// assembly time, so the server and the health page can always take the LATEST snapshot
// and must never sum them. Resting HR has no stored column and stays out of v1.
//
// The token lives in the iOS Keychain, never in source, UserDefaults, logs or exports.
// UI state shows sync time / counts / error category only — never health values.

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

    private var defaults: UserDefaults { .standard }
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

    private enum UploadError: LocalizedError {
        case badEndpoint
        case http(Int)
        case conflict
        case notJSON
        var errorDescription: String? {
            switch self {
            case .badEndpoint: return "invalid_endpoint"
            case .http(let code): return "http_\(code)"
            case .conflict: return "id_conflict"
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
        for day in try store.dailies(from: dailyFrom, to: now) {
            guard day.steps > 0 else { continue }
            let dayStamp = Self.nightStamp(day.day)
            let epochMs = Int64(now.timeIntervalSince1970 * 1000)
            rows.append(UploadSample(
                id: "oc1:steps:\(dayStamp):\(epochMs)",
                timestamp: Self.stamp(now),
                metric: "steps",
                value: .number(Double(day.steps)),
                unit: "count",
                source: "opencircuit",
                kind: "derived"))
        }
        return (rows, maxStart)
    }

    // Daytime readings live in a separate table and never advance the ring history cursor.
    // A short overlap covers writes at the boundary. Stable IDs make retries idempotent.
    private func collectDaytime(store: LocalStore, now: Date, manual: Bool) throws
        -> (rows: [UploadSample], newest: Date?) {
        let cursor = defaults.double(forKey: Keys.daytimeCursor)
        let from = manual || cursor <= 0
            ? now.addingTimeInterval(manual ? -7 * 86400 : -3 * 86400)
            : Date(timeIntervalSince1970: cursor - 60)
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

    private func collectSleep(store: LocalStore, now: Date) throws -> (rows: [UploadSample], maxUpdated: Date?) {
        let cursorEpoch = defaults.double(forKey: Keys.sleepCursor)
        let from = now.addingTimeInterval(cursorEpoch > 0 ? -30 * 24 * 3600 : -7 * 24 * 3600)
        let to = now.addingTimeInterval(24 * 3600)
        let nights = try store.sleepSummaries(from: from, to: to)
        var rows: [UploadSample] = []
        var maxUpdated: Date? = nil
        for night in nights {
            let updated = Self.isReal(night.updatedAt) ? night.updatedAt : Date(timeIntervalSince1970: 0)
            if cursorEpoch > 0, updated.timeIntervalSince1970 <= cursorEpoch { continue }
            let stamp = Self.nightStamp(night.night)
            let rev = Int(updated.timeIntervalSince1970)
            let onset = Self.isReal(night.sleepOnset) ? night.sleepOnset : night.inBedStart
            let wake = Self.isReal(night.sleepWake) ? night.sleepWake : night.inBedEnd
            guard Self.isReal(onset), Self.isReal(wake), wake > onset else { continue }
            func row(_ metric: String, _ at: Date, _ value: Value, _ unit: String, suffix: String = "") -> UploadSample {
                UploadSample(
                    id: "oc1:sleep:\(metric):\(stamp):r\(rev)\(suffix).ep-\(stamp)",
                    timestamp: Self.stamp(at),
                    metric: metric,
                    value: value,
                    unit: unit,
                    source: "opencircuit",
                    kind: "derived")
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
            for (idx, segment) in SleepHypnogramCodec.decode(night.hypnogramData).enumerated() {
                guard let stage = Self.stageMap[segment.stage] else { continue }
                rows.append(row("sleep_stage", segment.start, .text(stage), "stage", suffix: ":s\(idx)"))
            }
            if maxUpdated == nil || updated > maxUpdated! { maxUpdated = updated }
        }
        return (rows, maxUpdated)
    }

    // MARK: - Batching (≤1000 samples AND ≤900 KiB per request, time-ascending)

    private func makeBatches(_ rows: [UploadSample]) throws -> [[UploadSample]] {
        let encoder = JSONEncoder()
        let sorted = rows.sorted { $0.timestamp < $1.timestamp }
        var batches: [[UploadSample]] = []
        var current: [UploadSample] = []
        var bytes = 0
        for row in sorted {
            let size = try encoder.encode(row).count + 1
            if current.count >= 1000 || bytes + size > 900 * 1024 {
                batches.append(current)
                current = []
                bytes = 0
            }
            current.append(row)
            bytes += size
        }
        if !current.isEmpty { batches.append(current) }
        return batches
    }

    // MARK: - Post one batch; throws on ANY non-200 so cursors stay put

    private func post(_ rows: [UploadSample], token: String) async throws {
        guard let url = URL(string: endpointString) else { throw UploadError.badEndpoint }
        var request = URLRequest(url: url)
        request.httpMethod = "POST"
        request.timeoutInterval = 30
        request.setValue("application/json", forHTTPHeaderField: "Content-Type")
        request.setValue("Bearer \(token)", forHTTPHeaderField: "Authorization")
        request.httpBody = try JSONEncoder().encode(Batch(samples: rows))
        let (_, response) = try await URLSession.shared.data(for: request)
        guard let http = response as? HTTPURLResponse else { throw UploadError.notJSON }
        switch http.statusCode {
        case 200: return
        case 409: throw UploadError.conflict
        default: throw UploadError.http(http.statusCode)
        }
    }

    // MARK: - Synchronize

    /// One full round: collect → batch → post → advance cursors ONLY on full success.
    /// Safe to call from any trigger; concurrent rounds collapse onto `isSyncing`.
    /// `manual: true` does a 7-day full scan (catch-up after long gaps or a fresh pairing).
    func synchronize(manual: Bool = false, daytimeOnly: Bool = false) async {
        guard isEnabled, !isSyncing else { return }
        guard let token = KeychainToken.read(), !token.isEmpty else {
            defaults.set("token_missing", forKey: Keys.lastError)
            refreshPublishedState()
            return
        }
        guard let store = try? OpenCircuitApp.backgroundStore() else {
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
            let now = Date()
            let daytime = try collectDaytime(store: store, now: now, manual: manual)
            var rows = daytime.rows
            var maxStart: Date?
            var maxUpdated: Date?
            if !daytimeOnly || manual {
                let samples = try collectSamples(store: store, now: now, fullScan: manual)
                let sleep = try collectSleep(store: store, now: now)
                rows += samples.rows + sleep.rows
                maxStart = samples.maxStart
                maxUpdated = sleep.maxUpdated
            }
            lastRoundCount = rows.count
            if rows.isEmpty {
                defaults.set(Date().timeIntervalSince1970, forKey: Keys.lastSuccess)
                defaults.removeObject(forKey: Keys.lastError)
                refreshPublishedState()
                return
            }
            for batch in try makeBatches(rows) {
                try await post(batch, token: token)
            }
            // Every batch confirmed — NOW, and only now, the cursors move.
            if let newest = daytime.newest {
                let previous = defaults.double(forKey: Keys.daytimeCursor)
                defaults.set(max(previous, newest.timeIntervalSince1970), forKey: Keys.daytimeCursor)
            }
            if let maxStart { defaults.set(maxStart.timeIntervalSince1970, forKey: Keys.sampleCursor) }
            if let maxUpdated { defaults.set(maxUpdated.timeIntervalSince1970, forKey: Keys.sleepCursor) }
            defaults.set(Date().timeIntervalSince1970, forKey: Keys.lastSuccess)
            defaults.removeObject(forKey: Keys.lastError)
        } catch {
            defaults.set(error.localizedDescription, forKey: Keys.lastError)
        }
        refreshPublishedState()
    }

    /// Coalescing trigger for sync seams (post-persist, foreground). Waits a few seconds so
    /// a drain that persists samples then sleep produces ONE round, not two.
    private var triggerTask: Task<Void, Never>?
    private var scheduledAt: Date?
    private var syncAfterCurrent = false
    // A live/regular trigger upgrades a queued daytime-only upload, never the reverse.
    private var needsFullSync = false
    func syncSoon(delay: TimeInterval = 10, daytimeOnly: Bool = false) {
        guard isEnabled else { return }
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
            await synchronize(daytimeOnly: onlyDay)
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
