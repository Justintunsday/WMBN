"""Run the production lifecycle methods with fake CoreLocation and a suspended ETA provider."""
from pathlib import Path
import sys
import subprocess
import tempfile

root = Path(__file__).resolve().parents[1]
services = root / 'HKBusETA/Services'
location = (services / 'LocationService.swift').read_text().replace('import CoreLocation', '')
arrival = (services / 'ArrivalStore.swift').read_text()
refresh = arrival[arrival.index('    func refresh(force:'):arrival.index('    /// Restore the system')]
source = """
import Foundation
import Observation

enum CLAuthorizationStatus { case notDetermined, denied, restricted, authorizedWhenInUse, authorizedAlways }
let kCLLocationAccuracyHundredMeters = 100.0
protocol CLLocationManagerDelegate: AnyObject {}
final class CLLocation {}
final class CLLocationManager: @unchecked Sendable {
    weak var delegate: CLLocationManagerDelegate?
    var desiredAccuracy = 0.0
    var authorizationStatus = CLAuthorizationStatus.notDetermined
    var starts = 0
    func startUpdatingLocation() { starts += 1 }
    func stopUpdatingLocation() {}
    func requestWhenInUseAuthorization() {}
}
""" + location + """
extension LocationService {
    var fake: CLLocationManager { manager }
}
@MainActor @Observable final class Session {
    @ObservationIgnored private var flight: Task<Void, Never>?
    var updatedAt: Date?
    var error: String?
    var isRefreshing = false
    var calls = 0
    var gates: [CheckedContinuation<Void, Never>] = []
    private func performRefresh() async {
        calls += 1
        await withCheckedContinuation { gates.append($0) }
    }
""" + refresh + """
    func testResume() async -> Bool {
        let old = Task { await refresh() }
        while gates.isEmpty { await Task.yield() }
        cancel()
        let resumed = Task { await refresh() }
        guard flight?.isCancelled != true else { return false }
        while gates.count < 2 { await Task.yield() }
        gates[0].resume()
        await old.value
        guard calls == 2, flight != nil else { return false }
        var joining = false
        let joined = Task { joining = true; await refresh(force: true) }
        while !joining { await Task.yield() }
        guard calls == 2 else { return false }
        gates[1].resume()
        await resumed.value
        await joined.value
        return calls == 2 && flight == nil
    }
}
@main struct Check {
    @MainActor static func main() async {
        let location = LocationService()
        location.startUpdating()
        location.fake.authorizationStatus = .authorizedWhenInUse
        location.locationManagerDidChangeAuthorization(location.fake)
        location.stopUpdating()
        while !location.isAuthorized { await Task.yield() }
        let stopped = location.fake.starts == 0
        location.startUpdating()
        let resumed = location.fake.starts == 1
        let refreshed = await Session().testResume()
        print("background stayed stopped", stopped, "foreground started once", resumed, "refresh replaced and shared", refreshed)
        if !stopped || !resumed || !refreshed { exit(1) }
    }
}
"""
with tempfile.TemporaryDirectory() as directory:
    path = Path(directory) / 'Resume.swift'
    path.write_text(source)
    binary = path.with_suffix('')
    linker = ['-use-ld=lld'] if sys.platform.startswith('linux') else []
    subprocess.run(['swiftc', '-parse-as-library', *linker, path, '-o', binary], check=True)
    subprocess.run([binary], check=True, timeout=10)
