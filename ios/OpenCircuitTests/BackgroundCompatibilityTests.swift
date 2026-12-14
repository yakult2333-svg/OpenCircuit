import BackgroundTasks
import XCTest
import OpenCircuitKit
@testable import OpenCircuit

final class BackgroundCompatibilityTests: XCTestCase {
    private typealias Scheduler = BackgroundRefreshScheduler
    private let original = "com.standardsoftwaresolutions.opencircuit"
    private let installed = "com.standardsoftwaresolutions.opencircuit.EXAMPLE123"
    private var suffixes: [String] { [".bgrefresh", ".bgprocessing"] }

    private final class Tasks: BGTaskScheduling {
        var registered = [String]()
        var cancelled = [String]()
        var sent = [BGTaskRequest]()
        var permitted = Set<String>()
        func register(forTaskWithIdentifier id: String, using queue: DispatchQueue?,
                      launchHandler: @escaping (BGTask) -> Void) -> Bool {
            registered.append(id)
            return permitted.contains(id)
        }
        func cancel(taskRequestWithIdentifier id: String) { cancelled.append(id) }
        func submit(_ request: BGTaskRequest) throws {
            guard permitted.contains(request.identifier) else {
                throw NSError(domain: "BGTaskSchedulerErrorDomain", code: 3)
            }
            sent.append(request)
        }
    }

    private func make(_ id: String, allowed: [String], tasks: Tasks, defaults: UserDefaults) -> Scheduler {
        tasks.permitted = Set(allowed)
        return Scheduler(scheduler: tasks, now: { Date(timeIntervalSince1970: 1_800_000_000) },
                         window: { _ in nil }, pendingDefaults: defaults,
                         bindings: .init(info: ["CFBundleIdentifier": id,
                                                "BGTaskSchedulerPermittedIdentifiers": allowed,
                                                "UIBackgroundModes": ["fetch","processing","bluetooth-central"]]))
    }

    func testAppPlistAndInstallerVariantsThroughBothTasks() {
        let plist = Bundle.main.infoDictionary!
        XCTAssertEqual(Set(plist["BGTaskSchedulerPermittedIdentifiers"] as? [String] ?? []),
                       Set(suffixes.map { original + $0 }))
        XCTAssertTrue(Set(["fetch","processing","bluetooth-central"])
            .isSubset(of: Set(plist["UIBackgroundModes"] as? [String] ?? [])))
        for (bundle, prefix) in [(original,original), (installed,original), (installed,installed)] {
            let suite = UUID().uuidString
            let defaults = UserDefaults(suiteName: suite)!
            defer { defaults.removePersistentDomain(forName: suite) }
            let tasks = Tasks()
            let names = suffixes.map { prefix + $0 }
            let scheduler = make(bundle, allowed: names, tasks: tasks, defaults: defaults)
            XCTAssertTrue(scheduler.register { _ in })
            XCTAssertTrue(scheduler.registerProcessing { _ in })
            XCTAssertTrue(scheduler.schedule())
            XCTAssertTrue(scheduler.scheduleProcessing())
            XCTAssertTrue(scheduler.scheduleRefresh(notBefore: .distantPast))
            XCTAssertEqual(tasks.registered, names)
            XCTAssertEqual(tasks.cancelled, names + [names[0]])
            XCTAssertEqual(tasks.sent.map(\.identifier), tasks.cancelled)
            XCTAssertTrue(tasks.sent[0] is BGAppRefreshTaskRequest)
            XCTAssertTrue(tasks.sent[1] is BGProcessingTaskRequest)
            let pending = Scheduler.pendingSummary(tasks.sent, bindings: scheduler.bindings)
            XCTAssertFalse(pending.contains("none"))
            XCTAssertFalse((pending + scheduler.bindings.summary).contains("EXAMPLE123"))
            XCTAssertTrue(Scheduler.pendingSummary([tasks.sent[0]], bindings: scheduler.bindings)
                .contains("processing=none"))
        }
    }

    func testPendingProcessingDoesNotMaskNewBindingOrFailedSubmit() {
        let suite = UUID().uuidString
        let defaults = UserDefaults(suiteName: suite)!
        defer { defaults.removePersistentDomain(forName: suite) }
        let tasks = Tasks()
        let plain = make(original, allowed: suffixes.map { original + $0 }, tasks: tasks, defaults: defaults)
        XCTAssertTrue(plain.scheduleProcessing())
        let names = suffixes.map { installed + $0 }
        let changed = make(installed, allowed: names, tasks: tasks, defaults: defaults)
        tasks.permitted = []
        XCTAssertFalse(changed.scheduleProcessing())
        XCTAssertTrue(ObservabilityStore(defaults).metricRecords().contains {
            $0.detail.contains("BGTaskSchedulerErrorDomain 3")
        })
        tasks.permitted = Set(names)
        XCTAssertTrue(changed.scheduleProcessing())
        XCTAssertTrue(changed.scheduleProcessing())
        XCTAssertEqual(tasks.sent.map(\.identifier), [Scheduler.processingIdentifier, names[1]])
    }

    func testMissingAmbiguousAndForeignNamesCannotCancelOrSubmit() {
        let suite = UUID().uuidString
        let defaults = UserDefaults(suiteName: suite)!
        defer { defaults.removePersistentDomain(forName: suite) }
        let tasks = Tasks()
        let invalid = make(installed, allowed: [original + suffixes[0],installed + suffixes[0],
                                                "other" + suffixes[1]], tasks: tasks, defaults: defaults)
        XCTAssertFalse(invalid.register { _ in })
        XCTAssertFalse(invalid.registerProcessing { _ in })
        XCTAssertFalse(invalid.schedule())
        XCTAssertFalse(invalid.scheduleProcessing())
        XCTAssertFalse(invalid.scheduleRefresh(notBefore: Date()))
        XCTAssertTrue(invalid.bindings.summary.contains("refresh=ambiguous processing=missing"))
        XCTAssertTrue(tasks.registered.isEmpty && tasks.cancelled.isEmpty && tasks.sent.isEmpty)
        let partial = make(installed, allowed: [installed + suffixes[1]], tasks: tasks, defaults: defaults)
        XCTAssertFalse(partial.schedule())
        XCTAssertTrue(partial.scheduleProcessing())
        XCTAssertEqual(tasks.sent.map(\.identifier), [installed + suffixes[1]])
    }

    private let now = Date(timeIntervalSince1970: 1_800_000_000)
    private let ring = UUID()
    private var silent: [HistoryChannelTrace] {
        var all = HistoryChannelTrace(label: "all-day", channel: 3)
        all.exitReason = .quietNoPages
        var sleep = HistoryChannelTrace(label: "sleep", channel: 0)
        sleep.exitReason = .cancelled
        return [all,sleep]
    }

    func testUnansweredPreservesLastGoodDrainAndOriginalGates() {
        let suite = UUID().uuidString
        let defaults = UserDefaults(suiteName: suite)!
        defer { defaults.removePersistentDomain(forName: suite) }
        let store = EpochArchiveStore(namespace: ring.uuidString, defaults)
        var policy = HistoryDrainRetry()
        let good = now.addingTimeInterval(-3500)
        store.recordDrain(at: good)
        XCTAssertEqual(silent.map(\.outcome), [.noAck,.cancelled])
        XCTAssertTrue(policy.finishEmpty(ring: ring, store: store, automatic: true,
                                         traces: silent, now: now, saver: false))
        XCTAssertEqual(store.lastDrainAt, good)
        func decision(_ seconds: Double, _ night: Bool = false, _ quiet: Bool = false,
                      frame: Bool = true, saver: Bool = false) -> HistoryDrainRetry.Decision {
            policy.decision(ring: ring, store: store, now: now.addingTimeInterval(seconds),
                            gotFrame: frame, night: night, clockQuiet: quiet, saver: saver)
        }
        XCTAssertEqual(decision(99), .cadence)
        XCTAssertEqual(decision(299), .backoff)
        XCTAssertEqual(decision(300,true), .quiet)
        XCTAssertEqual(decision(300,false,true), .quiet)
        XCTAssertEqual(decision(300,frame:false), .waitingForFrame)
        XCTAssertEqual(decision(300,saver:true), .cadence)
        XCTAssertEqual(decision(300), .due)
        policy.finishEmpty(ring: ring, store: store, automatic: true, traces: silent,
                           now: now.addingTimeInterval(301), saver: false)
        XCTAssertEqual(decision(3900), .backoff)
        XCTAssertEqual(decision(3901), .due)
    }

    func testAcknowledgedEmptyPagesAndManualKeepNormalClock() {
        let suite = UUID().uuidString
        let defaults = UserDefaults(suiteName: suite)!
        defer { defaults.removePersistentDomain(forName: suite) }
        let store = EpochArchiveStore(namespace: ring.uuidString, defaults)
        var policy = HistoryDrainRetry()
        var acknowledged = silent[0]
        acknowledged.sawSyncAck = true
        XCTAssertEqual(acknowledged.outcome, .empty)
        var emptySignal = silent[0]; emptySignal.sawEmptyHistorySignal = true
        var marker = silent[0]; marker.endMarkerCount = 1
        var page = silent[0]; page.page47Count = 1
        var sport = silent[0]; sport.page4DCount = 1
        for trace in [acknowledged,emptySignal,marker,page,sport] {
            XCTAssertFalse(policy.finishEmpty(ring: ring, store: store, automatic: true,
                                              traces: [silent[1],trace], now: now, saver: false))
            XCTAssertEqual(store.lastDrainAt, now)
        }
        XCTAssertFalse(policy.finishEmpty(ring: ring, store: store, automatic: false,
                                          traces: silent, now: now.addingTimeInterval(5), saver: false))
        XCTAssertEqual(store.lastDrainAt, now.addingTimeInterval(5))
        XCTAssertFalse(HistoryDrainRetry.unanswered([]))
    }

    func testSessionInterruptionIsScopedAndSaverKeepsLongInterval() {
        let suite = UUID().uuidString
        let defaults = UserDefaults(suiteName: suite)!
        defer { defaults.removePersistentDomain(forName: suite) }
        var policy = HistoryDrainRetry()
        func decision(_ id: UUID, _ seconds: Double) -> HistoryDrainRetry.Decision {
            policy.decision(ring: id, store: EpochArchiveStore(namespace: id.uuidString, defaults),
                            now: now.addingTimeInterval(seconds), gotFrame: true, night: false,
                            clockQuiet: false, saver: true)
        }
        var active = silent[1]
        active.openWriteFailed = true
        XCTAssertTrue(policy.interrupt(ring: ring, completed: [silent[0]], active: active, now: now, saver: true))
        XCTAssertEqual(decision(UUID(), 0), .due)
        XCTAssertEqual(decision(ring, 10799), .backoff)
        XCTAssertEqual(decision(ring, 10800), .due)
        policy.clear(ring)
        active.page4CCount = 1
        XCTAssertFalse(policy.interrupt(ring: ring, completed: [silent[0]], active: active, now: now, saver: true))
        XCTAssertEqual(decision(ring, 0), .due)
    }
}
