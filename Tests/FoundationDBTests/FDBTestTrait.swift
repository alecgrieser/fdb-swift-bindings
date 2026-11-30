/*
 * FDBTestTrait.swift
 *
 * This source file is part of the FoundationDB open source project
 *
 * Copyright 2016-2026 Apple Inc. and the FoundationDB project authors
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

import FoundationDB
import Testing

struct FDBTestTrait: SuiteTrait, TestTrait, TestScoping {
    @TaskLocal static var db: FDBDatabase? = nil

    var isRecursive: Bool {
        false
    }

    func provideScope(for test: Test, testCase: Test.Case?, performing function: @concurrent @Sendable () async throws -> Void) async throws {
        // Share a single database for each test
        if let database = FDBTestTrait.db {
            try await runInEmptyKeyspace(database: database, performing: function)
        } else {
            try await runInDatabase {
                try await runInEmptyKeyspace(database: FDBTestTrait.db!, performing: function)
            }
        }
    }

    private func runInDatabase(performing function: @concurrent @Sendable () async throws -> Void) async throws {
        // Run using the default network options and cluster file.
        try await FDBClient.withDatabase(apiVersion: 710) { database in
            try await FDBTestTrait.$db.withValue(database) {
                try await function()
            }
        }
    }

    private func runInEmptyKeyspace(database: FDBDatabase, performing function: @concurrent @Sendable () async throws -> Void) async throws {
        try await database.run { transaction in
            // Clear all keys beginning with "test_"
            transaction.clearRange(beginKey: "test_", endKey: "test`")
        }
        try await function()
    }
}

extension Trait where Self == FDBTestTrait {
    static var fdb: Self { Self() }
}

struct TransactionTestTrait: TestTrait, TestScoping {
    @TaskLocal static var tr: FDBTransaction? = nil

    func provideScope(for test: Test, testCase: Test.Case?, performing function: @concurrent @Sendable () async throws -> Void) async throws {
        let db = FDBTestTrait.db!
        try await db.withTransaction { transction in
            try await TransactionTestTrait.$tr.withValue(transction) {
                try await function()
            }
        }
    }
}

extension Trait where Self == TransactionTestTrait {
    static var transaction: Self { Self() }
}
