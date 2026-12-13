import Foundation
import CryptoKit

/// Disposable evidence of one fully acknowledged scan. Never contains a sample,
/// timestamp of a measurement, endpoint, ring UUID, token or raw OpenCircuit ID.
/// Losing this cache costs a replay, never a shorter scan.
struct GatewayReadingReceipts {
    enum Stream: String, CaseIterable {
        case readings, daytime
        var key: String { "ghu.receipts.v1." + rawValue }
    }

    private struct Snapshot: Codable {
        let scope: String
        let saved: Date
        let fingerprints: Data
    }

    static let lifetime: TimeInterval = 72 * 3600
    private static let width = 16
    private static let limit = 16_384
    private let stream: Stream
    private let scope: String
    private let now: Date
    private let defaults: UserDefaults
    private var confirmed = Set<Data>()
    private var scanned = Set<Data>()
    private(set) var cold = true

    static func reset(in defaults: UserDefaults) {
        for stream in Stream.allCases { defaults.removeObject(forKey: stream.key) }
    }

    init(_ stream: Stream, scope: String, now: Date, defaults: UserDefaults) {
        self.stream = stream
        self.scope = scope
        self.now = now
        self.defaults = defaults
        guard let data = defaults.data(forKey: stream.key) else { return }
        guard let saved = try? PropertyListDecoder().decode(Snapshot.self, from: data),
              saved.scope == scope, saved.saved <= now, now.timeIntervalSince(saved.saved) < Self.lifetime,
              saved.fingerprints.count <= Self.limit * Self.width,
              saved.fingerprints.count.isMultiple(of: Self.width) else {
            defaults.removeObject(forKey: stream.key)
            return
        }
        cold = false
        let bytes = saved.fingerprints
        for offset in stride(from: 0, to: bytes.count, by: Self.width) {
            confirmed.insert(bytes.subdata(in: offset..<(offset + Self.width)))
        }
    }

    /// Manual replay bypasses suppression but can seed the next automatic scan.
    mutating func needsUpload(id: String, manual: Bool, retain: Bool) -> Bool {
        let fingerprint = Data(SHA256.hash(data: Data(id.utf8)).prefix(Self.width))
        if retain && scanned.count < Self.limit { scanned.insert(fingerprint) }
        return manual || !confirmed.contains(fingerprint)
    }

    /// Replace the last scan, rather than appending indefinitely. The capped
    /// subset is an optimization only; uncached rows still go over the wire.
    func confirm() {
        guard cold || scanned != confirmed else { return }
        var packed = Data(capacity: scanned.count * Self.width)
        for digest in scanned { packed.append(digest) }
        let snapshot = Snapshot(scope: scope, saved: now, fingerprints: packed)
        if let data = try? PropertyListEncoder().encode(snapshot) {
            defaults.set(data, forKey: stream.key)
        } else {
            defaults.removeObject(forKey: stream.key)
        }
    }
}
