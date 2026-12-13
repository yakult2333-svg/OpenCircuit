import Foundation
import SwiftData
import SwiftUI
import UniformTypeIdentifiers
import OpenCircuitKit

// A backup is evidence, not a replacement database. Only decode the original
// 23-byte ring records. Never trust a supplied total, sleep score or sample value.
enum ArchiveRecovery {
    struct Backup: Decodable {
        struct Meta: Decodable {
            let ringIdentifier: String
            let rangeStart, rangeEnd: String
        }
        struct Archive: Decodable {
            let ringID, firstEpoch, lastEpoch: String
            let recordsBase64: Data
            let recordCount: Int
        }
        let schemaVersion: Int
        let exportedAt: String
        let meta: Meta
        let epochArchive: [Archive]
    }

    enum Failure: LocalizedError {
        case format, ring, empty, changed, future
        var errorDescription: String? {
            switch self {
            case .format: return "需要 OpenCircuit 的原始 JSON 导出，文件不超过 16 MB。"
            case .ring: return "当前戒指与备份不匹配。请检查设备，未写入数据。"
            case .empty: return "没有可读取的戒指历史。"
            case .changed: return "本机数据有变化，请重新预览。"
            case .future: return "备份时间不符合当前设备时间，请检查日期。"
            }
        }
    }

    struct Point: Hashable {
        let metric: String
        let time: Date
        init(_ sample: QuantitySample) {
            metric = sample.kind.rawValue
            time = sample.start
        }
    }

    struct Preview {
        let ring: UUID
        let candidates: [QuantitySample]
        let missing: [QuantitySample]
        let conflicts: Int
        let skipped: Int
        // Only values at the proposed points. A change of one conflicting
        // value to another must also invalidate an open confirmation.
        let observed: [Point: Double]
        var unchanged: Int { candidates.count - missing.count - skipped - conflicts }
        var first: Date? { missing.map(\.start).min() }
        var last: Date? { missing.map(\.start).max() }
    }

    static let maxBytes = 16 * 1024 * 1024

    // Only report observed gaps between real points. Charging and taking the
    // ring off can produce the same gap as missing records.
    static func longestGap(_ times: [Date]) -> DateInterval? {
        let sorted = times.sorted()
        return zip(sorted, sorted.dropFirst())
            .compactMap { a, b -> DateInterval? in
                guard b.timeIntervalSince(a) >= 7200 else { return nil }
                return DateInterval(start: a, end: b)
            }.max { $0.duration < $1.duration }
    }

    static func decode(_ data: Data, ring: UUID, now: Date) throws -> [QuantitySample] {
        guard data.count <= maxBytes,
              let file = try? JSONDecoder().decode(Backup.self, from: data),
              file.schemaVersion == 3 else { throw Failure.format }
        let matching = file.epochArchive.filter { UUID(uuidString: $0.ringID) == ring }
        guard UUID(uuidString: file.meta.ringIdentifier) == ring,
              matching.count == 1, let archive = matching.first else { throw Failure.ring }
        guard (1...2048).contains(archive.recordCount),
              archive.recordsBase64.count == archive.recordCount * BulkRecord.length else {
            throw Failure.format
        }
        let iso = ISO8601DateFormatter()
        iso.formatOptions = [.withInternetDateTime, .withFractionalSeconds]
        let records = EpochArchive.decode(archive.recordsBase64)
        guard records.count == archive.recordCount,
              let first = records.first?.date(), let last = records.last?.date(),
              first == iso.date(from: archive.firstEpoch), last == iso.date(from: archive.lastEpoch),
              zip(records, records.dropFirst()).allSatisfy({ $0.0.counter < $0.1.counter }),
              last.timeIntervalSince(first) <= EpochArchive.retention,
              let start = iso.date(from: file.meta.rangeStart),
              let end = iso.date(from: file.meta.rangeEnd), start < end,
              let exported = iso.date(from: file.exportedAt) else { throw Failure.format }
        guard last <= exported, exported <= now.addingTimeInterval(300) else { throw Failure.future }
        // Use the same full-archive HRV calibration as the ring's normal drain.
        // No stored verdict is changed when the archived evidence is inconclusive.
        let samples = BulkSleep.samples(from: records, calibratedBy: records)
            .filter { $0.start >= start && $0.start < end && $0.start <= now }
        guard !samples.isEmpty else { throw Failure.empty }
        return samples
    }

    @MainActor
    static func activeRing() throws -> UUID {
        guard let id = RingScanner.persistedActiveRingID,
              let uuid = UUID(uuidString: id) else { throw Failure.ring }
        return uuid
    }

    @MainActor
    static func inspect(_ candidates: [QuantitySample], ring: UUID, store: LocalStore,
                        now: Date = Date()) throws -> Preview {
        guard let lo = candidates.map(\.start).min(), let hi = candidates.map(\.start).max()
            else { throw Failure.empty }
        let earliest = now.addingTimeInterval(-Double(LocalStore.sampleRetentionDays) * 86400)
        let owner = LocalStore.ownershipLog()
        var existing = [Point: Double]()
        let keys = Set(candidates.map(Point.init))
        for kind in [MetricKind.heartRate, .hrvSDNN, .respiratoryRate, .spo2] {
            let query = LocalStore.samplesDescriptor(kind: kind, from: lo, to: hi.addingTimeInterval(1))
            for row in try store.context.fetch(query) where row.deviceID == SyncDeviceID.ringConn.rawValue {
                guard let sample = row.sample, keys.contains(Point(sample)) else { continue }
                let key = Point(sample)
                if let previous = existing[key], previous != sample.value { throw Failure.changed }
                existing[key] = sample.value
            }
        }
        let observed = existing
        var conflicts = 0, skipped = 0
        var additions = [QuantitySample]()
        for sample in candidates {
            guard sample.start >= earliest, sample.start <= now, owner.owns(.ringConn, at: sample.start)
                else { skipped += 1; continue }
            let key = Point(sample)
            if let stored = existing[key] {
                if abs(stored - sample.value) > 0.000001 { conflicts += 1 }
                continue
            }
            existing[key] = sample.value
            additions.append(sample)
        }
        return Preview(ring: ring, candidates: candidates, missing: additions,
                       conflicts: conflicts, skipped: skipped, observed: observed)
    }

    @MainActor
    static func apply(_ preview: Preview, container: ModelContainer) throws -> Int {
        let count = try commit(preview, container: container, ring: activeRing())
        if count > 0 { SyncRevision.shared.readingsChanged() }
        return count
    }

    @MainActor
    static func commit(_ preview: Preview, container: ModelContainer, ring: UUID,
                       save: (ModelContext) throws -> Void = { try $0.save() }) throws -> Int {
        guard ring == preview.ring else { throw Failure.ring }
        // Isolate rollback from other unsaved work. No await between recheck and save.
        let context = ModelContext(container)
        context.autosaveEnabled = false
        let store = LocalStore(context)
        let current = try inspect(preview.candidates, ring: preview.ring, store: store)
        guard current.missing == preview.missing, current.observed == preview.observed,
              current.conflicts == preview.conflicts, current.skipped == preview.skipped
              else { throw Failure.changed }
        guard !current.missing.isEmpty else { return 0 }
        // BulkSleep has already validated each value. Insert only the four
        // decoded metrics into this isolated context, with no cursor writes.
        for sample in current.missing {
            guard [MetricKind.heartRate, .hrvSDNN, .respiratoryRate, .spo2].contains(sample.kind)
                else { throw Failure.format }
            context.insert(StoredSample(sample, device: .ringConn))
        }
        do { try save(context) } catch { context.rollback(); throw error }
        return current.missing.count
    }
}

@MainActor
struct ArchiveRecoverySection: View {
    @Environment(\.modelContext) private var context
    @State private var importing = false
    @State private var busy = false
    @State private var confirm = false
    @State private var preview: ArchiveRecovery.Preview?
    @State private var message: String?
    @State private var coverage: String?

    var body: some View {
        Section("OpenCircuit · RC-01") {
            Text("构建 \(Bundle.main.object(forInfoDictionaryKey: "CFBundleVersion") as? String ?? "未知") · 历史恢复 · 步数回退保护")
                .font(.caption).foregroundStyle(.secondary)
            if let coverage { Text(coverage).font(.caption).foregroundStyle(.secondary) }
            Button("选择 OpenCircuit 导出的 JSON 并预览") {
                preview = nil
                message = nil
                importing = true
            }.disabled(busy)
            if busy { ProgressView("核对中…") }
            if let p = preview {
                Text("可补 \(p.missing.count) 条，已有 \(p.unchanged) 条，冲突 \(p.conflicts) 条，超期或设备不符 \(p.skipped) 条。")
                if let first = p.first, let last = p.last {
                    Text("\(first.formatted()) 至 \(last.formatted())").font(.caption)
                    Text(counts(p.missing)).font(.caption)
                    Button("确认补回 \(p.missing.count) 条") { confirm = true }
                }
                Button("取消预览", role: .cancel) { preview = nil }
            }
            if let message { Text(message).font(.caption) }
            Text("仅补原始档案覆盖的心率、HRV、呼吸率和血氧（最长 30 小时，限近 30 天）。保留现有值，不修改步数、皮温和睡眠。网关和 Apple 健康沿用原同步设置，较早数据可能超出同步范围。")
                .font(.caption).foregroundStyle(.secondary)
        }
        .onAppear { checkCoverage() }
        .fileImporter(isPresented: $importing, allowedContentTypes: [.json]) { result in
            guard case .success(let url) = result else { message = "未能读取文件，请重新选择。"; return }
            busy = true
            Task { await load(url) }
        }
        .confirmationDialog("补回缺失的测量记录？", isPresented: $confirm, titleVisibility: .visible) {
            Button("补回到本机") {
                guard let p = preview else { return }
                preview = nil
                do {
                    let count = try ArchiveRecovery.apply(p, container: context.container)
                    checkCoverage()
                    message = "已补回 \(count) 条。再次导入同一份文件会跳过已有记录。"
                } catch { show(error) }
            }
            Button("取消", role: .cancel) {}
        } message: {
            Text("请确认这是你本人的导出。恢复后开启的同步服务可能会同步这些记录。")
        }
    }

    private func checkCoverage() {
        do {
            let now = Date()
            let q = LocalStore.samplesDescriptor(kind: .heartRate,
                from: now.addingTimeInterval(-48 * 3600), to: now)
            let reader = ModelContext(context.container)
            let times = try reader.fetch(q)
                .filter { $0.deviceID == SyncDeviceID.ringConn.rawValue }.map(\.start)
            guard let first = times.first, let last = times.last else {
                coverage = "近 48 小时没有戒指心率记录。可用导出文件核对。"
                return
            }
            var result = "近 48 小时戒指心率 \(times.count) 条，首条 \(first.formatted())，末条 \(last.formatted())。"
            if let gap = ArchiveRecovery.longestGap(times) {
                result += "最长间隔为 \(gap.start.formatted()) 至 \(gap.end.formatted())。充电或摘戒也会造成间隔。"
            }
            coverage = result
        } catch { coverage = "暂时无法核对本机心率记录。" }
    }

    private func counts(_ rows: [QuantitySample]) -> String {
        let items: [(MetricKind, String)] = [(.heartRate,"心率"),(.hrvSDNN,"HRV"),(.respiratoryRate,"呼吸率"),(.spo2,"血氧")]
        return items.map { kind, name in
            let n = rows.filter { $0.kind == kind }.count
            return "\(name) \(n)"
        }.joined(separator: " · ")
    }

    private func show(_ error: Error) {
        message = (error as? ArchiveRecovery.Failure)?.errorDescription ?? "无法完成操作，请检查文件及本机存储。"
    }

    private func load(_ url: URL) async {
        defer { busy = false }
        do {
            let ring = try ArchiveRecovery.activeRing()
            let samples = try await Task.detached(priority: .userInitiated) {
                let granted = url.startAccessingSecurityScopedResource()
                defer { if granted { url.stopAccessingSecurityScopedResource() } }
                let file = try FileHandle(forReadingFrom: url)
                defer { try? file.close() }
                guard try file.seekToEnd() <= UInt64(ArchiveRecovery.maxBytes) else {
                    throw ArchiveRecovery.Failure.format
                }
                try file.seek(toOffset: 0)
                let data = try file.read(upToCount: ArchiveRecovery.maxBytes + 1) ?? Data()
                return try ArchiveRecovery.decode(data, ring: ring, now: Date())
            }.value
            guard try ArchiveRecovery.activeRing() == ring else { throw ArchiveRecovery.Failure.ring }
            preview = try ArchiveRecovery.inspect(samples, ring: ring, store: LocalStore(ModelContext(context.container)))
        } catch { show(error) }
    }
}
