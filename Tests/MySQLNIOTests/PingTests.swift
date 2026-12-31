import Logging
@testable import MySQLNIO
import NIOCore
import NIOEmbedded
import Testing

@Suite("COM_PING")
struct PingTests {
    static let logger = Logger(label: "test.mysql-nio.ping") { _ in SwiftLogNoOpLogHandler() }

    /// A wire packet: 4-byte header (3-byte little-endian length + sequence id) and `payload`.
    static func packet(sequenceID: UInt8, payload: [UInt8]) -> ByteBuffer {
        var buffer = ByteBufferAllocator().buffer(capacity: 4 + payload.count)
        let length = payload.count
        buffer.writeInteger(UInt8(length & 0xFF))
        buffer.writeInteger(UInt8((length >> 8) & 0xFF))
        buffer.writeInteger(UInt8((length >> 16) & 0xFF))
        buffer.writeInteger(sequenceID)
        buffer.writeBytes(payload)
        return buffer
    }

    static func makeConnection() throws -> (EmbeddedChannel, MySQLConnection) {
        let sequence = MySQLPacketSequence()
        let handler = MySQLConnectionHandler(logger: logger, state: .commandPhase, sequence: sequence)
        handler.serverCapabilities = .clientDefault
        let channel = EmbeddedChannel()
        try channel.pipeline.syncOperations.addHandlers([
            ByteToMessageHandler(MySQLPacketDecoder(sequence: sequence, logger: logger)),
            MessageToByteHandler(MySQLPacketEncoder(sequence: sequence, logger: logger)),
            handler,
        ])
        try channel.connect(to: SocketAddress(ipAddress: "127.0.0.1", port: 3306)).wait()
        return (channel, MySQLConnection(channel: channel, logger: logger))
    }

    /// Reads the outbound packet the client wrote and returns its payload bytes.
    static func readOutboundPayload(from channel: EmbeddedChannel) throws -> [UInt8]? {
        guard var buffer = try channel.readOutbound(as: ByteBuffer.self), buffer.readableBytes >= 4 else {
            return nil
        }
        let length = Int(buffer.readInteger(as: UInt8.self)!) | Int(buffer.readInteger(as: UInt8.self)!) << 8
            | Int(buffer.readInteger(as: UInt8.self)!) << 16
        buffer.moveReaderIndex(forwardBy: 1) // sequence id
        return buffer.readBytes(length: length)
    }

    @Test("COM_PING sends [0x0E] and an OK_Packet completes the ping")
    func pingSendsComPingAndSucceedsOnOK() throws {
        let (channel, connection) = try Self.makeConnection()
        defer { _ = try? channel.finish() }

        let future = connection.ping()
        #expect(try Self.readOutboundPayload(from: channel) == [0x0E])

        // OK: header 0x00, affected rows 0, last insert id 0, status flags 0x0002, warnings 0
        var ok: [UInt8] = [0x00, 0x00, 0x00, 0x02, 0x00, 0x00, 0x00]
        ok += Array("ping ok".utf8) // info; ignored when CLIENT_SESSION_TRACK is not negotiated
        try channel.writeInbound(Self.packet(sequenceID: 1, payload: ok))

        try future.wait()
    }

    @Test("An ERR_Packet fails the ping with MySQLError.server and its code")
    func pingFailsWithServerError() throws {
        let (channel, connection) = try Self.makeConnection()
        defer { _ = try? channel.finish() }

        let future = connection.ping()
        #expect(try Self.readOutboundPayload(from: channel) == [0x0E])

        var err: [UInt8] = [0xFF, 0x28, 0x04] // 1064
        err += Array("#42000".utf8)
        err += Array("ping refused".utf8)
        try channel.writeInbound(Self.packet(sequenceID: 1, payload: err))

        do {
            try future.wait()
            Issue.record("expected MySQLError.server")
        } catch MySQLError.server(let packet) {
            #expect(packet.errorCode == .PARSE_ERROR)
            #expect(packet.sqlState == "42000")
            #expect(packet.errorMessage == "ping refused")
        }
    }

    @Test("Any reply other than OK / ERR fails the ping with MySQLError.protocolError")
    func pingFailsWithProtocolErrorOnUnexpectedReply() throws {
        let (channel, connection) = try Self.makeConnection()
        defer { _ = try? channel.finish() }

        let future = connection.ping()
        #expect(try Self.readOutboundPayload(from: channel) == [0x0E])
        try channel.writeInbound(Self.packet(sequenceID: 1, payload: [0x42, 0x00]))

        do {
            try future.wait()
            Issue.record("expected MySQLError.protocolError")
        } catch let error as MySQLError {
            #expect(error == .protocolError)
        }
    }

    @Test("A ping on a closed connection fails with MySQLError.closed instead of hanging")
    func pingOnClosedConnectionFailsClosed() throws {
        let (channel, connection) = try Self.makeConnection()
        let future = connection.ping()
        #expect(try Self.readOutboundPayload(from: channel) == [0x0E])
        _ = try channel.finish() // connection goes away while the ping is in flight

        do {
            try future.wait()
            Issue.record("expected MySQLError.closed")
        } catch let error as MySQLError {
            #expect(error == .closed)
        }
        do {
            try connection.ping().wait()
            Issue.record("expected MySQLError.closed")
        } catch let error as MySQLError {
            #expect(error == .closed)
        }
    }
}
