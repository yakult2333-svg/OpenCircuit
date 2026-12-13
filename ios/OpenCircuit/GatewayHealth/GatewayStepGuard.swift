import Foundation
import Security

// Local safety check for cumulative snapshots. Reserve BEFORE a possible network
// write: a timed-out request may already have succeeded. Never infer a delta.
struct GatewayStepGuard: Codable, Equatable {
    private(set) var totals: [String: Int] = [:]

    mutating func accept(day: String, steps: Int) -> Bool {
        guard steps >= totals[day, default: 0] else { return false }
        if steps > 0 { totals[day] = steps }
        return true
    }

    mutating func prune(before first: String) {
        totals = totals.filter { $0.key >= first }
    }

    // No step rows leave this function unless their high water marks are durable.
    static func prepare(_ days: [(String, Int)], window: String, first: String, today: String,
                        load: () throws -> GatewayStepGuard,
                        save: (GatewayStepGuard) throws -> Void) throws
        -> (send: [(String, Int)], flagged: [String]) {
        let old = try load()
        var history = old
        history.prune(before: window)
        let seen = Set(days.map { $0.0 })
        var flagged = history.totals.keys.filter {
            $0 >= first && $0 <= today && !seen.contains($0)
        }
        var send = [(String, Int)]()
        for (day, steps) in days where day >= window && day <= today {
            if !history.accept(day: day, steps: steps) {
                flagged.append(day)
            } else if steps > 0 {
                send.append((day, steps))
            }
        }
        if history != old { try save(history) }
        return (send, flagged.sorted())
    }

    // Separate, device-only Keychain item per endpoint/ring. No health values
    // in preferences, logs or error messages. Reinstall may lose access.
    enum Failure: Error { case unavailable }

    private static func query(_ scope: String) -> [String: Any] {
        [kSecClass as String: kSecClassGenericPassword,
         kSecAttrService as String: (Bundle.main.bundleIdentifier ?? "OpenCircuit") + ".gateway-step-guard.v1",
         kSecAttrAccount as String: scope]
    }

    static func load(_ scope: String) throws -> Self {
        var q = query(scope)
        q[kSecReturnData as String] = true
        q[kSecMatchLimit as String] = kSecMatchLimitOne
        var item: CFTypeRef?
        let status = SecItemCopyMatching(q as CFDictionary, &item)
        if status == errSecItemNotFound { return Self() }
        guard status == errSecSuccess, let data = item as? Data else { throw Failure.unavailable }
        return try JSONDecoder().decode(Self.self, from: data)
    }

    func save(_ scope: String) throws {
        let q = Self.query(scope)
        let data = try JSONEncoder().encode(self)
        let update = [kSecValueData as String: data] as CFDictionary
        let status = SecItemUpdate(q as CFDictionary, update)
        if status == errSecSuccess { return }
        guard status == errSecItemNotFound else { throw Failure.unavailable }
        var item = q
        item[kSecValueData as String] = data
        item[kSecAttrAccessible as String] = kSecAttrAccessibleAfterFirstUnlockThisDeviceOnly
        guard SecItemAdd(item as CFDictionary, nil) == errSecSuccess else { throw Failure.unavailable }
    }
}
