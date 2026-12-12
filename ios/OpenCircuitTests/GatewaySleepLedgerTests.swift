import XCTest
@testable import OpenCircuit

final class GatewaySleepLedgerTests: XCTestCase {
    private let day = "20261212"

    func testStableRetryAndManualReplayWithoutNewRevision() throws {
        let name = "GatewaySleepLedgerTests-\(UUID().uuidString)"
        let defaults = try XCTUnwrap(UserDefaults(suiteName: name))
        defer { defaults.removePersistentDomain(forName: name) }
        var ledger = GatewaySleepLedger(scope: "test", started: Date())
        let first = try XCTUnwrap(ledger.reserve(day, digest: "A", epoch: 100, replay: false))
        try ledger.save(to: defaults)
        var retry = try XCTUnwrap(GatewaySleepLedger.load(from: defaults))
        XCTAssertEqual(retry.reserve(day, digest: "A", epoch: 110, replay: false), first)
        retry.confirm([day])
        try retry.save(to: defaults)
        var restored = try XCTUnwrap(GatewaySleepLedger.load(from: defaults))
        for epoch in 111...186 {
            XCTAssertNil(restored.reserve(day, digest: "A", epoch: epoch, replay: false))
        }
        XCTAssertEqual(restored.reserve(day, digest: "A", epoch: 200, replay: true), first)

        defaults.set(100, forKey: "ghu.sleepCursor")
        HistoryResetNotice.record(at: Date(), in: defaults)
        XCTAssertNil(GatewaySleepLedger.load(from: defaults))
        XCTAssertNil(defaults.object(forKey: "ghu.sleepCursor"))
    }

    func testSameSecondEditsIncludingReturnAfterUncertainRequest() throws {
        var ledger = GatewaySleepLedger(scope: "test", started: Date())
        let first = try XCTUnwrap(ledger.reserve(day, digest: "A", epoch: 100, replay: false))
        ledger.confirm([day])
        let changed = try XCTUnwrap(ledger.reserve(day, digest: "B", epoch: 100, replay: false))
        // B could have reached the server before its response was lost.
        let reverted = try XCTUnwrap(ledger.reserve(day, digest: "A", epoch: 100, replay: false))
        XCTAssertGreaterThan(changed, first)
        XCTAssertGreaterThan(reverted, changed)
        ledger.confirm([day])
        XCTAssertNotNil(ledger.reserve("20261211", digest: "A", epoch: 50, replay: false))
        XCTAssertNil(ledger.reserve(day, digest: "A", epoch: 50, replay: false))
    }
}
