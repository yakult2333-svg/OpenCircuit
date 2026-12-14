import Foundation
import OpenCircuitKit

/// Process-local backoff for automatic history opens. Shared by replacement
/// sessions of the same ring. Never starts a task or overrides a successful drain.
struct HistoryDrainRetry {
    enum Decision: String {
        case quiet, waitingForFrame, cadence, backoff, due
    }

    private struct Hold {
        let started: Date
        let until: Date
    }

    private var holds: [UUID: Hold] = [:]

    static func unanswered(_ traces: [HistoryChannelTrace]) -> Bool {
        !traces.isEmpty && traces.allSatisfy {
            !$0.sawSyncAck && !$0.sawEmptyHistorySignal && !$0.sawAnyPage
                && $0.endMarkerCount == 0 && $0.recordsAdded == 0
        }
    }

    func decision(ring: UUID, store: EpochArchiveStore, now: Date, gotFrame: Bool,
                  night: Bool, clockQuiet: Bool, saver: Bool) -> Decision {
        guard HistoryDrainCadence.shouldDrain(.automatic, inSleepWindow: night,
                                              clockQuiet: clockQuiet, isDue: true) else { return .quiet }
        guard gotFrame else { return .waitingForFrame }
        guard HistoryDrainCadence.isDue(lastDrainAt: store.lastDrainAt, now: now,
                                        isNight: night, batterySaver: saver) else { return .cadence }
        if let hold = holds[ring], now >= hold.started, now < hold.until { return .backoff }
        return .due
    }

    /// An acknowledged empty poll is useful. Total silence says nothing about the
    /// ring's backlog. Leave the last good drain untouched in that case.
    @discardableResult
    mutating func finishEmpty(ring: UUID, store: EpochArchiveStore, automatic: Bool,
                              traces: [HistoryChannelTrace], now: Date, saver: Bool) -> Bool {
        guard automatic && Self.unanswered(traces) else {
            clear(ring)
            store.recordDrain(at: now)
            return false
        }
        hold(ring, now: now, saver: saver)
        return true
    }

    mutating func interrupt(ring: UUID, completed: [HistoryChannelTrace], active: HistoryChannelTrace?,
                            now: Date, saver: Bool) -> Bool {
        guard Self.unanswered(completed + (active.map { [$0] } ?? [])) else { return false }
        hold(ring, now: now, saver: saver)
        return true
    }

    /// Allow one earlier retry when the original cadence is due. Repeated failures
    /// fall back to the normal interval. No timer. No extra wake or connection.
    private mutating func hold(_ ring: UUID, now: Date, saver: Bool) {
        let interval = HistoryDrainCadence.interval(isNight: false, batterySaver: saver)
        let repeated = holds[ring].map { now >= $0.started && now < $0.started.addingTimeInterval(interval) } ?? false
        let delay = repeated || saver ? interval : ForegroundAutoSync.interval
        holds[ring] = Hold(started: now, until: now.addingTimeInterval(delay))
    }

    mutating func clear(_ ring: UUID) { holds.removeValue(forKey: ring) }
}
