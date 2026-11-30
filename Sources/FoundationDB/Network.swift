/*
 * Network.swift
 *
 * This source file is part of the FoundationDB open source project
 *
 * Copyright 2016-2025 Apple Inc. and the FoundationDB project authors
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
import CFoundationDB
import Synchronization

#if canImport(Darwin)
    import Darwin
#elseif canImport(Glibc)
    import Glibc
#endif

/// Singleton network manager for FoundationDB operations.
///
/// `FDBNetwork` manages the FoundationDB network layer, including initialization,
/// network thread management, and network option configuration. It follows the
/// singleton pattern to ensure only one network instance exists per process.
///
/// ## Usage Example
/// ```swift
/// let network = FDBNetwork.shared
/// try network.initialize(version: 740)
/// ```
final class FDBNetwork: Sendable, Destroyable {
    /// The shared singleton instance of the network manager. This shared singleton exists because
    /// FDB does not allow for multiple networks to be created on the same process. Even if the network
    /// is shutdown, the underlying C library will block and prevent a second network from starting.
    /// To get around this, we have to preserve the network object for the duration of the process.
    static let shared = Mutex<FDBNetwork?>(nil)

    let apiVersion: Int32
    let options: NetworkOptions

    /// The pthread handle for the network thread.
    private let networkThread = Mutex<pthread_t?>(nil)

    init(apiVersion: Int32, options: NetworkOptions) {
        self.apiVersion = apiVersion
        self.options = options
    }

    static func isInitialized() -> Bool {
        shared.withLock { network in
            network?.isInitialized ?? false
        }
    }

    static func selectApiVersion(apiVersion: Int32, options: NetworkOptions) throws {
        try shared.withLock { maybeNetwork in
            if let network = maybeNetwork {
                if network.apiVersion != apiVersion {
                    throw FDBError(.apiVersionAlreadySet)
                }
            } else {
                let network = FDBNetwork(apiVersion: apiVersion, options: options)
                try options.apply(network: network)
                try network.initialize()
                maybeNetwork = network
            }
        }
    }

    /// Initializes the FoundationDB network with the specified API version.
    ///
    /// This method performs the complete network initialization sequence:
    /// selecting the API version, setting up the network, and starting the network thread.
    ///
    /// - Parameter version: The FoundationDB API version to use.
    /// - Throws: `FDBError` if any step of initialization fails.
    func initialize() throws {
        try networkThread.withLock { networkThread in
            if networkThread != nil {
                throw FDBError(.networkAlreadySetup)
            }

            try selectAPIVersion()
            try setupNetwork()
            networkThread = try startNetwork()
        }
    }

    /// Stops the FoundationDB network and waits for the network thread to complete.
    func destroy() {
        _ = networkThread.withLock { networkThread in
            if networkThread == nil {
                return networkThread
            }

            // Call stop_network and wait for network thread to complete
            let error = fdb_stop_network()
            if error != 0 {
                fatalError("Failed to stop network in deinit: \(FDBError(code: error).description)")
            }

            if let thread = networkThread {
                pthread_join(thread, nil)
            }

            return nil
        }
    }

    /// Returns true if FDB network is initialized.
    public var isInitialized: Bool { networkThread.withLock { $0 != nil } }

    /// Sets a network option with an optional byte array value.
    ///
    /// - Parameters:
    ///   - value: Optional byte array value for the option.
    ///   - option: The network option to set.
    /// - Throws: `FDBError` if the option cannot be set.
    func setNetworkOption(to value: [UInt8]? = nil, forOption option: FDB.NetworkOption) throws {
        let error: Int32
        if let value = value {
            error = value.withUnsafeBytes { bytes in
                fdb_network_set_option(
                    FDBNetworkOption(option.rawValue),
                    bytes.bindMemory(to: UInt8.self).baseAddress,
                    Int32(value.count)
                )
            }
        } else {
            error = fdb_network_set_option(FDBNetworkOption(option.rawValue), nil, 0)
        }

        if error != 0 {
            throw FDBError(code: error)
        }
    }

    /// Sets a network option with a string value.
    ///
    /// - Parameters:
    ///   - value: String value for the option (automatically converted to UTF-8 bytes).
    ///   - option: The network option to set.
    /// - Throws: `FDBError` if the option cannot be set.
    func setNetworkOption(to value: String, forOption option: FDB.NetworkOption) throws {
        try setNetworkOption(to: [UInt8](value.utf8), forOption: option)
    }

    /// Sets a network option with an integer value.
    ///
    /// - Parameters:
    ///   - value: Integer value for the option (automatically converted to 64-bit bytes).
    ///   - option: The network option to set.
    /// - Throws: `FDBError` if the option cannot be set.
    func setNetworkOption(to value: Int, forOption option: FDB.NetworkOption) throws {
        let valueBytes = withUnsafeBytes(of: Int64(value)) { [UInt8]($0) }
        try setNetworkOption(to: valueBytes, forOption: option)
    }

    /// Selects the FoundationDB API version.
    ///
    /// - Parameter version: The API version to select.
    /// - Throws: `FDBError` if the API version cannot be selected.
    private func selectAPIVersion() throws {
        let error = fdb_select_api_version_impl(apiVersion, FDB_API_VERSION)
        if error != 0 {
            throw FDBError(code: error)
        }
    }

    /// Sets up the FoundationDB network layer.
    ///
    /// This method must be called before starting the network thread.
    ///
    /// - Throws: `FDBError` if network setup fails or if already set up.
    private func setupNetwork() throws {
        let error = fdb_setup_network()
        if error != 0 {
            throw FDBError(code: error)
        }
    }

    /// Starts the FoundationDB network thread.
    ///
    /// Creates and starts a pthread that runs the FoundationDB network event loop.
    /// The network must be set up before calling this method.
    private func startNetwork() throws -> pthread_t? {
        var thread = pthread_t(bitPattern: 0)
        let result = pthread_create(&thread, nil, { _ in
            let error = fdb_run_network()
            if error != 0 {
                fatalError("Network thread error: \(FDBError(code: error).description)")
            }
            return nil
        }, nil)

        if result != 0 {
            throw FDBError(.networkNotSetup)
        }

        return thread
    }
}
