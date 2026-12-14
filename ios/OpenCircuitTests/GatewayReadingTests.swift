import Foundation
import SwiftData
import XCTest
import OpenCircuitKit
@testable import OpenCircuit

/// Real uploader, temporary preferences, in-memory SwiftData and a receiver that
/// consumes the actual encoded request. No real token, BLE, HealthKit or network.
@MainActor
final class GatewayReadingTests: XCTestCase {
    @MainActor
    private final class Fixture {
        let suite = "R1Tests-" + UUID().uuidString
        let prefs: UserDefaults
        let store: LocalStore
        var now = Date(timeIntervalSince1970: 1_800_000_000)
        var ring: String?
        var attempts = 0, bytes = 0, rows = 0
        var accepted = [String: Data]()
        var metrics = [String]()
        var loseReply = 0, offline = 0, badAck = 0, conflict = 0
        var onReply: (() -> Void)?

        init() throws {
            prefs = try XCTUnwrap(UserDefaults(suiteName: suite))
            prefs.set(true, forKey: "ghu.enabled")
            prefs.set("https://test.invalid/ingest", forKey: "ghu.endpoint")
            let config = ModelConfiguration(isStoredInMemoryOnly: true)
            let container = try ModelContainer(for: StoredSample.self, StoredDaily.self,
                StoredSleepSummary.self, StoredDaytimeTemp.self, configurations: config)
            store = LocalStore(container: container)
        }

        func close() { prefs.removePersistentDomain(forName: suite) }

        func uploader() -> GatewayHealthUpload {
            GatewayHealthUpload(defaults: prefs, readToken: { "synthetic" },
                activeRing: { self.ring }, openStore: { self.store }, clock: { self.now },
                send: { request in try self.receive(request) })
        }

        func add(_ age: Double, _ value: Double = 68, _ kind: MetricKind = .heartRate) {
            store.context.insert(StoredSample(QuantitySample(kind: kind,
                start: now.addingTimeInterval(-age), value: value)))
        }

        func receive(_ request: URLRequest) throws -> (Data, URLResponse) {
            let url = try XCTUnwrap(request.url)
            XCTAssertTrue(url.host?.hasSuffix(".invalid") == true)
            XCTAssertEqual(request.httpMethod, "POST")
            let data = try XCTUnwrap(request.httpBody)
            let batch = try XCTUnwrap(JSONSerialization.jsonObject(with: data) as? [String: Any])
            let samples = try XCTUnwrap(batch["samples"] as? [[String: Any]])
            XCTAssertTrue((1...1000).contains(samples.count))
            XCTAssertLessThanOrEqual(data.count, 900 * 1024)
            attempts += 1
            rows += samples.count
            bytes += data.count
            if attempts == offline { throw URLError(.notConnectedToInternet) }
            let status = attempts == conflict ? 409 : 200
            let response = try XCTUnwrap(HTTPURLResponse(url: url, statusCode: status, httpVersion: nil, headerFields: nil))
            if status != 200 { return (Data(),response) }
            let before = accepted.count
            for s in samples {
                let key = url.absoluteString + "|" + (try XCTUnwrap(s["id"] as? String))
                let payload = try JSONSerialization.data(withJSONObject: s, options: .sortedKeys)
                if let old = accepted[key] { XCTAssertEqual(old,payload) }
                accepted[key] = payload
                metrics.append(try XCTUnwrap(s["metric"] as? String))
            }
            onReply?()
            if attempts == loseReply { throw URLError(.timedOut) }
            let added = accepted.count - before
            let ack = ["received": samples.count, "inserted": added,
                       "duplicates": samples.count - added + (attempts == badAck ? 1 : 0)]
            return (try JSONSerialization.data(withJSONObject: ack),response)
        }
    }

    func testWireSavingsAndSameUniqueSet() async throws {
        let ref = try Fixture(), optimized = try Fixture()
        defer { ref.close(); optimized.close() }
        for f in [ref,optimized] {
            let kinds: [MetricKind] = [.heartRate,.hrvSDNN,.respiratoryRate,.spo2,.temperature]
            let values: [Double] = [68,41,15.125,0.97,34.25]
            for i in 0..<1980 { f.add(900 + Double(i)*115, values[i%5], kinds[i%5]) }
            try f.store.context.save()
            let initial = f.uploader()
            await initial.synchronize()
            XCTAssertNil(initial.lastError)
            XCTAssertEqual(f.accepted.count,1980)
            f.bytes = 0; f.rows = 0; f.attempts = 0
        }
        for round in 1...3 {
            // Same scanner, same cursors, no suppression for the control.
            GatewayReadingReceipts.reset(in: ref.prefs)
            for f in [ref,optimized] {
                f.now.addTimeInterval(45)
                f.add(1); f.add(2, 44, .hrvSDNN); f.add(3600 + Double(round), 15, .respiratoryRate)
                try f.store.context.save()
                let client = f.uploader() // recreate between rounds
                await client.synchronize()
                XCTAssertNil(client.lastError)
            }
            XCTAssertEqual(ref.accepted,optimized.accepted)
        }
        XCTAssertEqual(ref.rows,5958)
        XCTAssertEqual(optimized.rows,9)
        XCTAssertEqual(optimized.accepted.count,1989)
        XCTAssertEqual(ref.attempts,6)
        XCTAssertEqual(optimized.attempts,3)
        XCTAssertLessThan(optimized.bytes,ref.bytes/100)
        print("R1_WIRE control=\(ref.rows),\(ref.bytes),\(ref.attempts) candidate=\(optimized.rows),\(optimized.bytes),\(optimized.attempts) unique=\(optimized.accepted.count)")
    }

    func testLostSecondReplyOfflineConflictAndBadAck() async throws {
        let f = try Fixture()
        defer { f.close() }
        for i in 1...1001 { f.add(Double(i)) }
        try f.store.context.save()
        f.loseReply = 2
        let first = f.uploader()
        await first.synchronize()
        XCTAssertNotNil(first.lastError)
        XCTAssertTrue(ObservabilityStore(f.prefs).metricRecords().contains {
            $0.source == "gateway-round" && $0.detail.contains("result=failed")
        })
        XCTAssertEqual(f.accepted.count,1001)
        XCTAssertNil(f.prefs.data(forKey: GatewayReadingReceipts.Stream.readings.key))
        XCTAssertNil(f.prefs.object(forKey: "ghu.sampleCursor"))
        let retry = f.uploader()
        await retry.synchronize()
        XCTAssertNil(retry.lastError)
        XCTAssertTrue(ObservabilityStore(f.prefs).metricRecords().contains {
            $0.source == "gateway-round" && $0.detail.contains("result=acknowledged")
                && !$0.detail.contains("test.invalid") && !$0.detail.contains("synthetic")
        })
        XCTAssertEqual(f.rows,2002)
        XCTAssertEqual(f.accepted.count,1001)
        await retry.synchronize()
        XCTAssertEqual(f.attempts,4)
        let cursor = f.prefs.double(forKey: "ghu.sampleCursor")
        f.now.addTimeInterval(10)
        f.add(2)
        try f.store.context.save()
        f.offline = 5; f.conflict = 6; f.badAck = 7
        for _ in 5...7 {
            await retry.synchronize()
            XCTAssertNotNil(retry.lastError)
            XCTAssertEqual(f.prefs.double(forKey: "ghu.sampleCursor"),cursor)
            XCTAssertEqual(retry.lastRoundCount,1)
        }
        await retry.synchronize()
        XCTAssertNil(retry.lastError)
        XCTAssertEqual(retry.lastRoundCount,1)
        await retry.synchronize()
        XCTAssertEqual(f.attempts,8)
        XCTAssertEqual(f.accepted.count,1002)
    }

    func testLateCrossMidnightCorrectionDaytimeAndManualRepair() async throws {
        let f = try Fixture()
        defer { f.close() }
        f.now = Calendar.current.startOfDay(for: f.now).addingTimeInterval(-60)
        f.add(4)
        f.add(5*86400, 44, .hrvSDNN)
        try f.store.recordDaytimeTemperature(33, at: f.now.addingTimeInterval(-2))
        let client = f.uploader()
        await client.synchronize()
        XCTAssertEqual(client.lastRoundCount,2)
        let rawCursor = f.prefs.double(forKey:"ghu.sampleCursor")
        f.now.addTimeInterval(120)
        f.add(71*3600, 45, .hrvSDNN) // out of order
        f.add(124, 72) // same time as the original, corrected value
        try f.store.recordDaytimeTemperature(33.5, at: f.now.addingTimeInterval(-1))
        await client.synchronize(daytimeOnly:true)
        XCTAssertEqual(client.lastRoundCount,1)
        XCTAssertEqual(f.metrics.last,"skin_temperature_day")
        XCTAssertEqual(f.prefs.double(forKey:"ghu.sampleCursor"),rawCursor)
        await client.synchronize()
        XCTAssertEqual(client.lastRoundCount,2)
        XCTAssertEqual(f.accepted.count,5)
        await client.synchronize()
        XCTAssertEqual(client.lastRoundCount,0)
        f.accepted.removeAll() // server loss: explicit repair must bypass receipts
        await client.synchronize(manual:true)
        XCTAssertEqual(client.lastRoundCount,6)
        XCTAssertEqual(f.accepted.count,6)
        XCTAssertNil(client.lastError)
        await client.synchronize()
        XCTAssertEqual(client.lastRoundCount,0)
    }

    func testScopeChangeResetInvalidAndExpiredReceipts() async throws {
        let f = try Fixture()
        defer { f.close() }
        f.add(2)
        try f.store.recordDaytimeTemperature(33,at:f.now.addingTimeInterval(-1000))
        try f.store.recordDaytimeTemperature(34,at:f.now.addingTimeInterval(-2))
        let client = f.uploader()
        await client.synchronize()
        XCTAssertEqual(client.lastRoundCount,3)
        f.prefs.set("https://other.invalid/ingest", forKey:"ghu.endpoint")
        await client.synchronize()
        XCTAssertEqual(client.lastRoundCount,3)
        XCTAssertEqual(f.accepted.count,6)
        f.ring = UUID().uuidString
        await client.synchronize()
        XCTAssertEqual(client.lastRoundCount,3)
        await client.synchronize()
        XCTAssertEqual(client.lastRoundCount,0)
        let key = GatewayReadingReceipts.Stream.readings.key
        f.prefs.set(Data([1,2,3]),forKey:key)
        await client.synchronize()
        XCTAssertEqual(client.lastRoundCount,1)
        HistoryResetNotice.record(at:f.now,in:f.prefs)
        XCTAssertNil(f.prefs.data(forKey:key))
        await client.synchronize()
        XCTAssertEqual(client.lastRoundCount,3)
        f.now.addTimeInterval(73*3600)
        await client.synchronize()
        XCTAssertEqual(client.lastRoundCount,2) // raw cursor overlap plus last daytime reading
        f.add(1)
        try f.store.context.save()
        f.onReply = { f.ring = UUID().uuidString }
        await client.synchronize()
        XCTAssertNotNil(client.lastError)
        f.onReply = nil
        await client.synchronize()
        XCTAssertNil(client.lastError)
        XCTAssertGreaterThanOrEqual(client.lastRoundCount,1)
    }

    func testSleepReceiptAndStepsStayIndependent() async throws {
        let f = try Fixture()
        defer { f.close() }
        f.ring = UUID().uuidString
        let day = Calendar.current.startOfDay(for:f.now)
        let steps = StoredDaily(day:day,steps:150)
        f.store.context.insert(steps)
        let night = StoredSleepSummary(night:day, asleepMin:420,
            sleepOnset:f.now.addingTimeInterval(-8*3600),sleepWake:f.now.addingTimeInterval(-3600),
            updatedAt:f.now)
        f.store.context.insert(night)
        f.add(2)
        try f.store.context.save()
        let client = f.uploader()
        await client.synchronize()
        XCTAssertNil(client.lastError)
        XCTAssertEqual(f.metrics.filter{$0=="sleep_end"}.count,1)
        XCTAssertEqual(f.metrics.filter{$0=="steps"}.count,1)
        f.now.addTimeInterval(10)
        await client.synchronize()
        XCTAssertEqual(client.lastRoundCount,1)
        XCTAssertEqual(f.metrics.last,"steps")
        f.now.addTimeInterval(10)
        steps.steps = 20
        f.add(1,73)
        try f.store.context.save()
        await client.synchronize()
        XCTAssertNotNil(client.stepWarning)
        XCTAssertEqual(client.lastRoundCount,1)
        XCTAssertEqual(f.metrics.last,"heart_rate")
        XCTAssertEqual(f.metrics.filter{$0=="sleep_end"}.count,1)
        XCTAssertEqual(f.metrics.filter{$0=="steps"}.count,2)
    }
}
