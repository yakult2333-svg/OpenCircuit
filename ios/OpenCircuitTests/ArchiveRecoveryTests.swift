import Foundation
import XCTest
import SwiftData
import OpenCircuitKit
@testable import OpenCircuit

final class ArchiveRecoveryTests: XCTestCase {
    private let ring = UUID()

    private func fixture(_ now: Date, count: Int = 1, version: Int = 3) throws -> Data {
        let counter = UInt32(now.timeIntervalSince1970 - Double(Command.syncEpoch) - 600)
        let time = Date(timeIntervalSince1970: Double(Command.syncEpoch) + Double(counter))
        var record = Data()
        var be = counter.bigEndian
        withUnsafeBytes(of: &be) { record.append(contentsOf: $0) }
        record.append(contentsOf: [68, 32, 12, 120, 96])
        record.append(Data(repeating: 0, count: BulkRecord.length - record.count))
        let iso = ISO8601DateFormatter()
        iso.formatOptions = [.withInternetDateTime, .withFractionalSeconds]
        let archive: [String: Any] = [
            "ringID": ring.uuidString, "recordCount": count, "recordsBase64": record.base64EncodedString(),
            "firstEpoch": iso.string(from: time), "lastEpoch": iso.string(from: time)
        ]
        let json: [String: Any] = [
            "schemaVersion": version, "exportedAt": iso.string(from: now),
            "meta": ["ringIdentifier": ring.uuidString,
                     "rangeStart": iso.string(from: time.addingTimeInterval(-1)),
                     "rangeEnd": iso.string(from: now)],
            "epochArchive": [archive],
            "daily": [["steps": 50000]],
            "samples": [["kind": "heartRate", "value": 123]]
        ]
        return try JSONSerialization.data(withJSONObject: json)
    }

    func testRejectInvalidBackups() throws {
        let now = Date()
        let file = try fixture(now)
        XCTAssertThrowsError(try ArchiveRecovery.decode(file, ring: UUID(), now: now))
        XCTAssertThrowsError(try ArchiveRecovery.decode(fixture(now, count: 2), ring: ring, now: now))
        XCTAssertThrowsError(try ArchiveRecovery.decode(fixture(now, version: 4), ring: ring, now: now))
        XCTAssertThrowsError(try ArchiveRecovery.decode(file, ring: ring, now: now.addingTimeInterval(-900)))
        XCTAssertThrowsError(try ArchiveRecovery.decode(Data(file.prefix(16)), ring: ring, now: now))
    }

    @MainActor
    func testRecoveryIsAdditiveAndIdempotent() throws {
        let now = Date()
        let samples = try ArchiveRecovery.decode(fixture(now), ring: ring, now: now)
        XCTAssertEqual(samples.count, 4)
        let hr = try XCTUnwrap(samples.first { $0.kind == .heartRate })
        XCTAssertEqual(hr.value, 68)
        let config = ModelConfiguration(isStoredInMemoryOnly: true)
        let container = try ModelContainer(for: StoredSample.self, configurations: config)
        let store = LocalStore(container: container)
        let original = LocalStore.ownershipLog
        LocalStore.ownershipLog = { DeviceOwnershipLog(entries: []) }
        defer { LocalStore.ownershipLog = original }
        let conflict = QuantitySample(kind: .heartRate, start: hr.start, value: 72)
        _ = try store.insertLiveReadings([conflict])
        let first = try ArchiveRecovery.inspect(samples, ring: ring, store: store, now: now)
        XCTAssertEqual(first.conflicts, 1)
        XCTAssertEqual(first.missing.count, 3)
        XCTAssertEqual(try store.context.fetchCount(FetchDescriptor<StoredSample>()), 1)
        XCTAssertEqual(try store.insertLiveReadings(first.missing).count, 3)
        let next = try ArchiveRecovery.inspect(samples, ring: ring, store: store, now: now)
        XCTAssertTrue(next.missing.isEmpty)
        XCTAssertEqual(next.conflicts, 1)
        XCTAssertTrue(try store.insertLiveReadings(first.missing).isEmpty)
        XCTAssertEqual(try store.context.fetchCount(FetchDescriptor<StoredSample>()), 4)
        let expired = try ArchiveRecovery.inspect(samples, ring: ring, store: store,
                                                   now: now.addingTimeInterval(31 * 86400))
        XCTAssertEqual(expired.skipped, 4)
    }

    @MainActor
    func testPreviewRecheckRollbackAndRetry() throws {
        let now = Date()
        let samples = try ArchiveRecovery.decode(fixture(now), ring: ring, now: now)
        let config = ModelConfiguration(isStoredInMemoryOnly: true)
        let container = try ModelContainer(for: StoredSample.self, configurations: config)
        let original = LocalStore.ownershipLog
        LocalStore.ownershipLog = { DeviceOwnershipLog(entries: []) }
        defer { LocalStore.ownershipLog = original }
        let store = LocalStore(container: container)
        let request = FetchDescriptor<StoredSample>()
        let empty = try ArchiveRecovery.inspect(samples, ring: ring, store: store)
        XCTAssertEqual(try ModelContext(container).fetchCount(request), 0)
        XCTAssertThrowsError(try ArchiveRecovery.commit(empty, container: container, ring: UUID()))
        let row = StoredSample(QuantitySample(kind: .heartRate, start: samples[0].start, value: 71))
        store.context.insert(row)
        try store.context.save()
        XCTAssertThrowsError(try ArchiveRecovery.commit(empty, container: container, ring: ring))
        let conflict = try ArchiveRecovery.inspect(samples, ring: ring, store: store)
        row.value = 72
        try store.context.save()
        XCTAssertThrowsError(try ArchiveRecovery.commit(conflict, container: container, ring: ring))
        let fresh = try ArchiveRecovery.inspect(samples, ring: ring, store: store)
        XCTAssertEqual(fresh.conflicts, 1)
        var attempted = false
        XCTAssertThrowsError(try ArchiveRecovery.commit(fresh, container: container, ring: ring) { writer in
            attempted = true
            XCTAssertTrue(writer.hasChanges)
            throw CocoaError(.fileWriteOutOfSpace)
        })
        XCTAssertTrue(attempted)
        XCTAssertEqual(try ModelContext(container).fetch(request).map(\.value), [72])
        XCTAssertEqual(try ArchiveRecovery.commit(fresh, container: container, ring: ring), 3)
        let next = try ArchiveRecovery.inspect(samples, ring: ring, store: LocalStore(ModelContext(container)))
        XCTAssertEqual(try ArchiveRecovery.commit(next, container: container, ring: ring), 0)
        XCTAssertEqual(try ModelContext(container).fetchCount(request), 4)
    }

    func testCoverageGapOnlyBetweenMeasurements() {
        let t = Date()
        XCTAssertNil(ArchiveRecovery.longestGap([t]))
        XCTAssertNil(ArchiveRecovery.longestGap([t, t.addingTimeInterval(3600)]))
        let times = [t.addingTimeInterval(10800), t, t.addingTimeInterval(3600)]
        XCTAssertEqual(ArchiveRecovery.longestGap(times)?.duration, 7200)
    }

    func testPreparedBeforeTimeoutAndKeychainFailure() throws {
        var disk = GatewayStepGuard()
        let a = "20260101", b = "20260102"
        func plan(_ days: [(String, Int)]) throws -> (send: [(String, Int)], flagged: [String]) {
            try GatewayStepGuard.prepare(days, window: a, first: a, today: b,
                load: { disk }, save: { disk = $0 })
        }
        _ = try plan([(a, 3100)]) // no HTTP acknowledgement
        XCTAssertEqual(disk.totals[a], 3100)
        let retry = try plan([(a, 412), (b, 12)])
        XCTAssertEqual(retry.flagged, [a])
        XCTAssertEqual(retry.send.map { $0.1 }, [12])
        XCTAssertEqual(try plan([(b, 13)]).flagged, [a])
        XCTAssertEqual(try plan([(a, 3100), (b, 13)]).send.count, 2)
        XCTAssertThrowsError(try GatewayStepGuard.prepare([(a, 3200)], window: a, first: a, today: b,
            load: { throw GatewayStepGuard.Failure.unavailable }, save: { _ in XCTFail() }))
        XCTAssertThrowsError(try GatewayStepGuard.prepare([(a, 3200)], window: a, first: a, today: b,
            load: { disk }, save: { _ in throw GatewayStepGuard.Failure.unavailable }))
        XCTAssertEqual(disk.totals[a], 3100)
        disk = GatewayStepGuard() // reinstall: only the server can detect the drop
        XCTAssertEqual(try plan([(a, 412)]).send.count, 1)
    }

    func testStepRegressionSameDayOnly() throws {
        var guardrail = GatewayStepGuard()
        XCTAssertTrue(guardrail.accept(day: "20260101", steps: 3180))
        let encoded = try JSONEncoder().encode(guardrail)
        guardrail = try JSONDecoder().decode(GatewayStepGuard.self, from: encoded)
        XCTAssertFalse(guardrail.accept(day: "20260101", steps: 413))
        XCTAssertFalse(guardrail.accept(day: "20260101", steps: 0))
        XCTAssertEqual(guardrail.totals["20260101"], 3180)
        XCTAssertTrue(guardrail.accept(day: "20260102", steps: 5))
        XCTAssertTrue(guardrail.accept(day: "20260101", steps: 3180))
        XCTAssertTrue(guardrail.accept(day: "20260101", steps: 3190))
        guardrail.prune(before: "20260102")
        XCTAssertEqual(guardrail.totals, ["20260102": 5])
    }
}
