import Logging
@testable import MySQLNIO
import NIOCore
import NIOEmbedded
import NIOSSL
import Testing

/// Patch: connection handshake character set is configurable (issue #55) instead of being
/// hard-coded to .utf8mb4 (255, utf8mb4_0900_ai_ci) in SSLRequest and HandshakeResponse41.
@Suite("Connection handshake character set")
struct CharsetTests {
    static let logger = Logger(label: "test.mysql-nio.charset") { _ in SwiftLogNoOpLogHandler() }

    /// A MySQL 8.0 greeting advertising CLIENT_PROTOCOL_41 | CLIENT_PLUGIN_AUTH |
    /// CLIENT_SECURE_CONNECTION | CLIENT_CONNECT_WITH_DB | CLIENT_LONG_PASSWORD |
    /// CLIENT_TRANSACTIONS, auth plugin mysql_native_password.
    static let greetingPayload: [UInt8] = {
        var payload: [UInt8] = []
        payload.append(0x0a)
        payload.append(contentsOf: Array("8.0.33-dolt".utf8))
        payload.append(0x00)
        payload.append(contentsOf: [0x01, 0x00, 0x00, 0x00])
        payload.append(contentsOf: [0x31, 0x32, 0x33, 0x34, 0x35, 0x36, 0x37, 0x38])
        payload.append(0x00)
        payload.append(contentsOf: [0xff, 0xf7])
        payload.append(0x21)
        payload.append(contentsOf: [0x02, 0x00])
        payload.append(contentsOf: [0x7f, 0x80])
        payload.append(0x15)
        payload.append(contentsOf: [UInt8](repeating: 0x00, count: 10))
        payload.append(contentsOf: [
            0x39, 0x41, 0x42, 0x43, 0x44, 0x45, 0x46, 0x47, 0x48, 0x49, 0x4a, 0x4b, 0x00,
        ])
        payload.append(contentsOf: Array("mysql_native_password".utf8))
        payload.append(0x00)
        return payload
    }()

    static func makeHandshakeChannel(
        characterSet: MySQLProtocol.CharacterSet? = nil,
        tlsConfiguration: TLSConfiguration? = nil
    ) throws -> (EmbeddedChannel, EventLoopPromise<Void>) {
        let channel = EmbeddedChannel()
        let sequence = MySQLPacketSequence()
        let done = channel.eventLoop.makePromise(of: Void.self)
        var state = MySQLConnectionHandler.HandshakeState(
            username: "root",
            database: "test",
            password: "",
            tlsConfiguration: tlsConfiguration,
            enforceTLS: false,
            serverHostname: nil,
            done: done
        )
        if let characterSet {
            state.characterSet = characterSet
        }
        let handler = MySQLConnectionHandler(logger: logger, state: .handshake(state), sequence: sequence)
        try channel.pipeline.syncOperations.addHandler(handler)
        return (channel, done)
    }

    @Test("HandshakeState.characterSet defaults to .utf8mb4 = 255")
    func handshakeStateDefault() throws {
        let channel = EmbeddedChannel()
        defer { _ = try? channel.finish() }
        let done = channel.eventLoop.makePromise(of: Void.self)
        defer { done.fail(MySQLError.closed) }
        let state = MySQLConnectionHandler.HandshakeState(
            username: "root",
            database: "test",
            password: "",
            tlsConfiguration: nil,
            enforceTLS: false,
            serverHostname: nil,
            done: done
        )
        #expect(state.characterSet == .utf8mb4)
        #expect(state.characterSet.rawValue == 255)
    }

    @Test(arguments: [
        (MySQLProtocol.CharacterSet.utf8mb4, UInt8(255)),
        (MySQLProtocol.CharacterSet.latin1, UInt8(8)),
        (MySQLProtocol.CharacterSet.binary, UInt8(63)),
        (MySQLProtocol.CharacterSet.utf8, UInt8(33)),
        (MySQLProtocol.CharacterSet(rawValue: 45), UInt8(45)), // utf8mb4_general_ci
    ])
    func handshakeResponseCarriesTheConfiguredCharacterSet(characterSet: MySQLProtocol.CharacterSet, expected: UInt8) throws {
        let (channel, done) = try Self.makeHandshakeChannel(characterSet: characterSet)
        defer {
            done.fail(MySQLError.closed)
            _ = try? channel.finish()
        }
        _ = try channel.connect(to: SocketAddress(ipAddress: "127.0.0.1", port: 3306)).wait()
        try channel.writeInbound(MySQLPacket(payload: ByteBuffer(bytes: Self.greetingPayload)))

        var response = try #require(try channel.readOutbound(as: MySQLPacket.self))
        // Byte 8 of the HandshakeResponse41 payload is the one-byte character_set field:
        // 4 capability flags + 4 max packet size before it. (Read it before decode() consumes the payload.)
        let rawCharacterSet = response.payload.getInteger(at: 8, as: UInt8.self)
        let decoded = try response.decode(MySQLPacket.HandshakeResponse41.self, capabilities: .clientDefault)
        #expect(decoded.characterSet.rawValue == expected)
        #expect(decoded.username == "root")
        #expect(decoded.database == "test")
        #expect(rawCharacterSet == expected)
    }

    @Test("Without an explicit character set the handshake response still announces 255 (utf8mb4_0900_ai_ci)")
    func handshakeResponseDefaultsTo255() throws {
        let (channel, done) = try Self.makeHandshakeChannel()
        defer {
            done.fail(MySQLError.closed)
            _ = try? channel.finish()
        }
        _ = try channel.connect(to: SocketAddress(ipAddress: "127.0.0.1", port: 3306)).wait()
        try channel.writeInbound(MySQLPacket(payload: ByteBuffer(bytes: Self.greetingPayload)))

        let response = try #require(try channel.readOutbound(as: MySQLPacket.self))
        #expect(response.payload.getInteger(at: 8, as: UInt8.self) == 255)
    }

    @Test("SSLRequest carries the configured character set in its one-byte character_set field")
    func sslRequestEncodesCharacterSet() throws {
        let capabilities: MySQLProtocol.CapabilityFlags = [.CLIENT_PROTOCOL_41, .CLIENT_SSL]
        for (characterSet, expected) in [
            (MySQLProtocol.CharacterSet.utf8mb4, UInt8(255)),
            (.latin1, UInt8(8)),
            (.binary, UInt8(63)),
        ] {
            let request = MySQLProtocol.SSLRequest(capabilities: capabilities, maxPacketSize: 0, characterSet: characterSet)
            let packet = try MySQLPacket.encode(request, capabilities: [])
            #expect(packet.payload.readableBytes == 4 + 4 + 1 + 23)
            #expect(packet.payload.getInteger(at: 8, as: UInt8.self) == expected)
        }
    }
}
