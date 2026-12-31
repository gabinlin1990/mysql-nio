import Logging
@testable import MySQLNIO
import NIOCore
import NIOEmbedded
import Testing

/// `simpleQuery(_:onColumns:onRow:)` (tDb patch, tag `1.10.0-tdb.2`): the
/// column definitions of a result set reach the caller even when the result
/// set has zero rows.
@Suite("simpleQuery reports result-set columns")
struct SimpleQueryColumnsTests {
    private static func makePacketBuffer(sequenceID: UInt8, payload: [UInt8]) -> ByteBuffer {
        var buffer = ByteBufferAllocator().buffer(capacity: 4 + payload.count)
        let length = payload.count
        buffer.writeInteger(UInt8(length & 0xFF))
        buffer.writeInteger(UInt8((length >> 8) & 0xFF))
        buffer.writeInteger(UInt8((length >> 16) & 0xFF))
        buffer.writeInteger(sequenceID)
        buffer.writeBytes(payload)
        return buffer
    }

    private static func makeCommandPhaseConnection() throws -> (EmbeddedChannel, MySQLConnection) {
        let logger = Logger(label: "test.mysql-nio.simple-query-columns")
        let sequence = MySQLPacketSequence()
        let handler = MySQLConnectionHandler(
            logger: logger,
            state: .commandPhase,
            sequence: sequence
        )
        handler.serverCapabilities = .clientDefault

        let channel = EmbeddedChannel()
        try channel.pipeline.syncOperations.addHandlers([
            ByteToMessageHandler(MySQLPacketDecoder(sequence: sequence, logger: logger)),
            MessageToByteHandler(MySQLPacketEncoder(sequence: sequence, logger: logger)),
            handler,
        ])
        let addr = try SocketAddress(ipAddress: "127.0.0.1", port: 3306)
        try channel.connect(to: addr).wait()
        return (channel, MySQLConnection(channel: channel, logger: logger))
    }

    private static func readOutboundCommandByte(from channel: EmbeddedChannel) throws -> UInt8? {
        guard var buffer = try channel.readOutbound(as: ByteBuffer.self) else {
            return nil
        }
        guard buffer.readableBytes >= 5 else { return nil }
        buffer.moveReaderIndex(forwardBy: 4)
        return buffer.readInteger(as: UInt8.self)
    }

    private static func lengthEncoded(_ text: String) -> [UInt8] {
        precondition(text.utf8.count < 251)
        return [UInt8(text.utf8.count)] + Array(text.utf8)
    }

    /// Payload of a `ColumnDefinition41` for a VAR_STRING column named `name`
    /// (utf8mb4_0900_ai_ci = 255, table `t`, physical name `name`).
    private static func columnDefinitionPayload(name: String) -> [UInt8] {
        var bytes = lengthEncoded("def") + lengthEncoded("db") + lengthEncoded("t") + lengthEncoded("t")
        bytes += lengthEncoded(name) + lengthEncoded(name)
        bytes += [0x0C, 0xFF, 0x00]          // fixed length, collation id 255 (two bytes)
        bytes += [255, 0, 0, 0]              // column length
        bytes += [0xFD]                      // VAR_STRING
        bytes += [0, 0, 0, 0, 0]             // flags, decimals, filler
        return bytes
    }

    /// OK packet that ends a result set when CLIENT_DEPRECATE_EOF is on:
    /// header 0xFE, affected_rows 0, last_insert_id 0, status 0x0002, warnings 0.
    private static let resultSetTerminatorPayload: [UInt8] = [0xFE, 0x00, 0x00, 0x02, 0x00, 0x00, 0x00]

    /// `SELECT 1 AS a, 2 AS b WHERE 1=0`: column count, two column
    /// definitions, then the terminating OK without a single row packet.
    @Test("Zero-row result set: onColumns gets the column names, onRow never fires")
    func zeroRowResultSetReportsColumns() throws {
        let (channel, connection) = try Self.makeCommandPhaseConnection()
        defer { _ = try? channel.finish() }

        nonisolated(unsafe) var seenColumns: [[String]] = []
        nonisolated(unsafe) var seenRows = 0
        let future = connection.simpleQuery(
            "SELECT 1 AS a, 2 AS b WHERE 1=0",
            onColumns: { columns in seenColumns.append(columns.map(\.name)) },
            onRow: { _ in seenRows += 1 }
        )
        #expect(try Self.readOutboundCommandByte(from: channel) == 0x03) // COM_QUERY

        try channel.writeInbound(Self.makePacketBuffer(sequenceID: 1, payload: [0x02])) // column count = 2
        // Columns are not reported while the definitions are still arriving.
        #expect(seenColumns.isEmpty)
        try channel.writeInbound(Self.makePacketBuffer(sequenceID: 2, payload: Self.columnDefinitionPayload(name: "a")))
        #expect(seenColumns.isEmpty)
        try channel.writeInbound(Self.makePacketBuffer(sequenceID: 3, payload: Self.columnDefinitionPayload(name: "b")))
        // Reported as soon as the last column definition is decoded — before the
        // result set terminates, so it does not depend on a row ever arriving.
        #expect(seenColumns == [["a", "b"]])
        try channel.writeInbound(Self.makePacketBuffer(sequenceID: 4, payload: Self.resultSetTerminatorPayload))

        try future.wait()
        #expect(seenColumns == [["a", "b"]])
        #expect(seenRows == 0)
    }

    /// Same headers with a row: `onColumns` fires once, before the row.
    @Test("Non-empty result set: columns reported once and before the first row")
    func nonEmptyResultSetReportsColumnsBeforeRows() throws {
        let (channel, connection) = try Self.makeCommandPhaseConnection()
        defer { _ = try? channel.finish() }

        nonisolated(unsafe) var events: [String] = []
        let future = connection.simpleQuery(
            "SELECT 1 AS a, 2 AS b",
            onColumns: { columns in events.append("columns:" + columns.map(\.name).joined(separator: ",")) },
            onRow: { row in events.append("row:" + row.values.map { $0.flatMap { String(buffer: $0) } ?? "NULL" }.joined(separator: ",")) }
        )
        #expect(try Self.readOutboundCommandByte(from: channel) == 0x03)

        try channel.writeInbound(Self.makePacketBuffer(sequenceID: 1, payload: [0x02]))
        try channel.writeInbound(Self.makePacketBuffer(sequenceID: 2, payload: Self.columnDefinitionPayload(name: "a")))
        try channel.writeInbound(Self.makePacketBuffer(sequenceID: 3, payload: Self.columnDefinitionPayload(name: "b")))
        try channel.writeInbound(Self.makePacketBuffer(sequenceID: 4, payload: [0x01, 0x31, 0x01, 0x32])) // "1", "2"
        try channel.writeInbound(Self.makePacketBuffer(sequenceID: 5, payload: Self.resultSetTerminatorPayload))

        try future.wait()
        #expect(events == ["columns:a,b", "row:1,2"])
    }

    /// `UPDATE`/`DDL`/`SET`: an OK packet, no result set — `onColumns([])` once.
    @Test("No result set: onColumns is called once with an empty array")
    func okPacketReportsEmptyColumns() throws {
        let (channel, connection) = try Self.makeCommandPhaseConnection()
        defer { _ = try? channel.finish() }

        nonisolated(unsafe) var seenColumns: [[String]] = []
        nonisolated(unsafe) var seenRows = 0
        let future = connection.simpleQuery(
            "UPDATE t SET a = 1",
            onColumns: { columns in seenColumns.append(columns.map(\.name)) },
            onRow: { _ in seenRows += 1 }
        )
        #expect(try Self.readOutboundCommandByte(from: channel) == 0x03)

        // OK packet: header 0x00, affected_rows 1, last_insert_id 0, status 0x0002, warnings 0.
        try channel.writeInbound(Self.makePacketBuffer(sequenceID: 1, payload: [0x00, 0x01, 0x00, 0x02, 0x00, 0x00, 0x00]))

        try future.wait()
        #expect(seenColumns == [[]])
        #expect(seenRows == 0)
    }

    /// ERR packet: the query fails and `onColumns` is not called at all.
    @Test("Error packet: onColumns is not called")
    func errorPacketDoesNotReportColumns() throws {
        let (channel, connection) = try Self.makeCommandPhaseConnection()
        defer { _ = try? channel.finish() }

        nonisolated(unsafe) var seenColumns: [[String]] = []
        let future = connection.simpleQuery(
            "SELECT * FROM missing",
            onColumns: { columns in seenColumns.append(columns.map(\.name)) },
            onRow: { _ in }
        )
        #expect(try Self.readOutboundCommandByte(from: channel) == 0x03)

        // ERR packet: 0xFF, error code 1146 (ER_NO_SUCH_TABLE), '#', SQLSTATE "42S02", message.
        var payload: [UInt8] = [0xFF, 0x7A, 0x04, 0x23]
        payload += Array("42S02".utf8)
        payload += Array("Table 'db.missing' doesn't exist".utf8)
        try channel.writeInbound(Self.makePacketBuffer(sequenceID: 1, payload: payload))

        do {
            try future.wait()
            Issue.record("Expected the query to fail with the server error")
        } catch let error as MySQLError {
            guard case .server(let packet) = error else {
                Issue.record("Unexpected MySQLError: \(error)")
                return
            }
            #expect(packet.errorCode.rawValue == 1146)
        }
        #expect(seenColumns.isEmpty)
    }
}
