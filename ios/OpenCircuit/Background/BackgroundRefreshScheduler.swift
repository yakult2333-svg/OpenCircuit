import BackgroundTasks
import Foundation
import OpenCircuitKit

protocol BGTaskScheduling {
    func register(forTaskWithIdentifier identifier: String,
                  using queue: DispatchQueue?,
                  launchHandler: @escaping (BGTask) -> Void) -> Bool
    func cancel(taskRequestWithIdentifier identifier: String)
    func submit(_ taskRequest: BGTaskRequest) throws
}

extension BGTaskScheduler: BGTaskScheduling {}

struct BackgroundRefreshScheduler {
    static let identifier = "com.standardsoftwaresolutions.opencircuit.bgrefresh"
    static let refreshInterval: TimeInterval = 15 * 60

    /// Separate BGProcessingTask (#45). A processing task gets a much longer runtime window than
    /// the ~30 s BGAppRefreshTask ceiling, so the optical-HR poll can finally clear its ~60 s
    /// warm-up in the background. HONEST: iOS schedules processing tasks at its own discretion
    /// (commonly overnight while charging), so this improves the odds of a real background HR
    /// lock but does NOT guarantee a daytime one.
    static let processingIdentifier = "com.standardsoftwaresolutions.opencircuit.bgprocessing"

    /// Some installers rewrite both the bundle ID and the permitted task names.
    /// Others rewrite only the bundle ID. Match the actual declaration, never a suffix alone.
    struct Binding {
        let name: String
        let source: String
        let valid: Bool

        init(original: String, suffix: String, bundleID: String?, allowed: [String]) {
            let installed = bundleID.map { $0 + suffix }
            let matches = Set(allowed.filter { $0 == original || $0 == installed })
            valid = matches.count == 1
            // A rejected binding never reaches register, cancel or submit.
            name = valid ? matches.first! : original
            source = valid ? (name == original ? "original" : "installed")
                           : (matches.isEmpty ? "missing" : "ambiguous")
        }
    }

    struct Bindings {
        static let installed = Bindings(info: Bundle.main.infoDictionary ?? [:])
        let refresh: Binding
        let processing: Binding
        let summary: String

        init(info: [String: Any]) {
            let id = info["CFBundleIdentifier"] as? String
            let allowed = info["BGTaskSchedulerPermittedIdentifiers"] as? [String] ?? []
            let modes = Set(info["UIBackgroundModes"] as? [String] ?? [])
            refresh = Binding(original: BackgroundRefreshScheduler.identifier,
                              suffix: ".bgrefresh", bundleID: id, allowed: allowed)
            processing = Binding(original: BackgroundRefreshScheduler.processingIdentifier,
                                 suffix: ".bgprocessing", bundleID: id, allowed: allowed)
            summary = "refresh=\(refresh.source) processing=\(processing.source) "
                + "fetch=\(modes.contains("fetch")) process=\(modes.contains("processing")) "
                + "ble=\(modes.contains("bluetooth-central"))"
        }
    }

    let bindings: Bindings
    /// Ask for the processing task less often than the app refresh — it's the heavier, longer
    /// run, and iOS coalesces/throttles these regardless.
    static let processingInterval: TimeInterval = 60 * 60

    private let scheduler: BGTaskScheduling
    private let now: () -> Date
    private let window: (Date) -> DateInterval?
    private let pendingDefaults: UserDefaults

    init(scheduler: BGTaskScheduling = BGTaskScheduler.shared,
         now: @escaping () -> Date = Date.init,
         window: @escaping (Date) -> DateInterval? = BackgroundRefreshScheduler.defaultWindow,
         pendingDefaults: UserDefaults = .standard,
         bindings: Bindings = .installed) {
        self.bindings = bindings
        self.scheduler = scheduler
        self.now = now
        self.window = window
        self.pendingDefaults = pendingDefaults
    }

    /// Tonight's (or the in-progress) sleep window from the manual/default schedule
    /// (`SleepScheduleDefaults`) — the same fallback `RingSession.isInSleepWindow` uses before
    /// its async learned-window resolution. A rough window is fine: `earliestBeginDate` is only
    /// a lower bound. Injectable so tests stay deterministic.
    static func defaultWindow(now: Date) -> DateInterval? {
        let defaults = UserDefaults.standard
        SleepScheduleDefaults.register(defaults)
        return BackgroundSyncPolicy.relevantWindow(
            now: now,
            bedMinutes: defaults.integer(forKey: SleepScheduleDefaults.bedMinutes),
            wakeMinutes: defaults.integer(forKey: SleepScheduleDefaults.wakeMinutes))
    }

    @discardableResult
    func register(launchHandler: @escaping (BGTask) -> Void) -> Bool {
        guard bindings.refresh.valid else { return false }
        return scheduler.register(
            forTaskWithIdentifier: bindings.refresh.name,
            using: nil,
            launchHandler: launchHandler
        )
    }

    @discardableResult
    func registerProcessing(launchHandler: @escaping (BGTask) -> Void) -> Bool {
        guard bindings.processing.valid else { return false }
        return scheduler.register(
            forTaskWithIdentifier: bindings.processing.name,
            using: nil,
            launchHandler: launchHandler
        )
    }

    func makeRequest() -> BGAppRefreshTaskRequest {
        let request = BGAppRefreshTaskRequest(identifier: bindings.refresh.name)
        request.earliestBeginDate = aimedDate(fallbackInterval: Self.refreshInterval)
        return request
    }

    func makeProcessingRequest() -> BGProcessingTaskRequest {
        let request = BGProcessingTaskRequest(identifier: bindings.processing.name)
        request.earliestBeginDate = aimedDate(fallbackInterval: Self.processingInterval)
        // It needs the longer WINDOW, not the charger — a daytime HR read shouldn't require power.
        // (iOS still tends to defer processing tasks to charging/idle, but we don't mandate it.)
        request.requiresExternalPower = false
        request.requiresNetworkConnectivity = false
        return request
    }

    /// Aim the request at the moment it's worth granting (#119): the normal interval by day, but
    /// once bedtime is near (or in progress) the coming morning instead — an in-window grant does
    /// no drain (overnight-quiet gate) and a wasted run deprioritizes the next.
    private func aimedDate(fallbackInterval: TimeInterval) -> Date {
        BackgroundSyncPolicy.aimedFireDate(now: now(), sleepWindow: window(now()),
                                           fallbackInterval: fallbackInterval)
    }

    @discardableResult
    func schedule() -> Bool {
        submit(makeRequest(), binding: bindings.refresh, label: "refresh")
    }

    /// Submit the processing request, unless the one already pending aims at about the same time or
    /// earlier. This runs at the start and end of every run and every time the app leaves the front;
    /// resubmitting each time pushed `earliestBeginDate` an hour out again, so an app opened (or
    /// refreshed) more often than hourly kept its only long background window from ever coming due.
    @discardableResult
    func scheduleProcessing() -> Bool {
        let request = makeProcessingRequest()
        let aim = request.earliestBeginDate ?? now()
        if bindings.processing.valid,
           Self.keepsPendingProcessing(pending: pendingProcessingAim(), newAim: aim, now: now()) {
            return true
        }
        let submitted = submit(request, binding: bindings.processing, label: "processing")
        if submitted {
            pendingDefaults.set(aim, forKey: Self.pendingProcessingAimKey)
            pendingDefaults.set(processingCacheScope, forKey: Self.pendingProcessingBuildKey)
        } else {
            pendingDefaults.removeObject(forKey: Self.pendingProcessingAimKey)
        }
        return submitted
    }

    /// When the processing request this app last submitted comes due. Only trusted from the same
    /// build: an update may not keep pending requests, and resubmitting once costs nothing.
    private func pendingProcessingAim() -> Date? {
        guard pendingDefaults.string(forKey: Self.pendingProcessingBuildKey) == processingCacheScope else { return nil }
        return pendingDefaults.object(forKey: Self.pendingProcessingAimKey) as? Date
    }

    /// Keep the pending request when it is still in the future and the new aim is no earlier and less
    /// than one `processingInterval` later (a morning aim at bedtime is further, and replaces it).
    static func keepsPendingProcessing(pending: Date?, newAim: Date, now: Date) -> Bool {
        guard let pending, pending > now else { return false }
        return newAim >= pending && newAim.timeIntervalSince(pending) < processingInterval
    }

    static let pendingProcessingAimKey = "bg.processing.pendingAim.v1"
    static let pendingProcessingBuildKey = "bg.processing.pendingAimBuild.v1"
    private var processingCacheScope: String {
        let build = Bundle.main.object(forInfoDictionaryKey: "CFBundleVersion") as? String ?? ""
        return build + ":" + bindings.processing.name
    }

    /// The Helio Strap only (#233 item 5): the next app-refresh request at `date`, at least a minute
    /// from now, instead of the aimed date, when a strap night is still inside its settle margin (or
    /// its record may be late after the woke-up event), so its Health write doesn't wait for the next
    /// generic grant. The ring never calls this; its requests (`schedule()`, `makeRequest()`) are
    /// unchanged.
    @discardableResult
    func scheduleRefresh(notBefore date: Date) -> Bool {
        let request = BGAppRefreshTaskRequest(identifier: bindings.refresh.name)
        request.earliestBeginDate = max(date, now().addingTimeInterval(Self.minimumRefreshDelay))
        return submit(request, binding: bindings.refresh, label: "refresh (strap night margin)")
    }

    /// `scheduleRefresh(notBefore:)`'s floor.
    static let minimumRefreshDelay: TimeInterval = 60

    /// Cancel any duplicate then submit, recording the REAL outcome into the Diagnostics metric log
    /// (#bg-observability). The old `#if DEBUG print` swallowed submit failures, so on a
    /// device/TestFlight build a request iOS rejected on EVERY call (Background App Refresh
    /// unavailable, or the identifier missing from `BGTaskSchedulerPermittedIdentifiers`) was
    /// indistinguishable from a healthy schedule — `recordScheduled` fired regardless. That is
    /// exactly how "no background sync ever runs" hides. We now persist success/failure (+ the
    /// named reason) so the export can trace it.
    @discardableResult
    private func submit(_ request: BGTaskRequest, binding: Binding, label: String) -> Bool {
        guard binding.valid, request.identifier == binding.name else {
            ObservabilityStore(pendingDefaults).recordMetricEvent(
                source: "bgschedule", detail: "\(label): skipped binding=\(binding.source)")
            return false
        }
        scheduler.cancel(taskRequestWithIdentifier: request.identifier)
        do {
            try scheduler.submit(request)
            ObservabilityStore(pendingDefaults).recordMetricEvent(
                source: "bgschedule", detail: "\(label): submitted ok (earliest \(Self.stamp(request)))")
            return true
        } catch {
            ObservabilityStore(pendingDefaults).recordMetricEvent(
                source: "bgschedule", detail: "\(label): SUBMIT FAILED — \(Self.describe(error))")
            #if DEBUG
            print("Unable to schedule background \(label): \(error)")
            #endif
            return false
        }
    }

    /// Snapshot what iOS actually has QUEUED for us, into the Diagnostics metric log. The decisive
    /// triage signal: if this shows zero pending right after `schedule()`, the submit is silently
    /// failing; if it shows our two identifiers yet the handler never runs, iOS simply isn't
    /// granting (throttle/conditions), not a wiring bug. Uses the real scheduler singleton (a
    /// device-only diagnostic), so it reflects true system state, not an injected test mock.
    func probePendingRequests() {
        let names = bindings
        BGTaskScheduler.shared.getPendingTaskRequests { requests in
            let summary = Self.pendingSummary(requests, bindings: names)
            ObservabilityStore().recordMetricEvent(source: "bgpending", detail: summary)
        }
    }

    static func pendingSummary(_ requests: [BGTaskRequest], bindings: Bindings) -> String {
        func status(_ binding: Binding) -> String {
            guard binding.valid else { return binding.source }
            guard let request = requests.first(where: { $0.identifier == binding.name }) else { return "none" }
            return request.earliestBeginDate.map(iso) ?? "asap"
        }
        return "refresh=\(status(bindings.refresh)) processing=\(status(bindings.processing))"
    }

    /// Human-readable reason for a `BGTaskScheduler` submit failure so the log names the actual
    /// cause. The top suspects for "no background run ever" are `unavailable` (refresh off) and
    /// `notPermitted` (identifier not declared in Info.plist).
    static func describe(_ error: Error) -> String {
        let ns = error as NSError
        guard ns.domain == "BGTaskSchedulerErrorDomain" else {
            return "\(ns.domain) code \(ns.code): \(ns.localizedDescription)"
        }
        switch ns.code {
        case 1:  return "unavailable — Background App Refresh is off/restricted for this app or device"
        case 2:  return "tooManyPendingTaskRequests"
        case 3:  return "notPermitted (BGTaskSchedulerErrorDomain 3) — check permitted identifiers and background modes"
        default: return "BGTaskScheduler code \(ns.code): \(ns.localizedDescription)"
        }
    }

    private static func iso(_ date: Date) -> String { ISO8601DateFormatter().string(from: date) }
    private static func stamp(_ request: BGTaskRequest) -> String {
        request.earliestBeginDate.map(iso) ?? "asap"
    }
}
