import Darwin
import Dispatch
import Foundation
import Logging
@testable import MySQLNIO
import NIOCore
import NIOEmbedded
import NIOPosix
import Testing

@Suite("MySQLQueryCommand Mid-Flight Failure Lifecycle")
struct MySQLQueryCommandLifecycleTests {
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

    private static func makePrepareOKBuffer(
        sequenceID: UInt8 = 1,
        statementID: UInt32 = 42,
        numColumns: UInt16 = 1,
        numParams: UInt16 = 1,
        warningCount: UInt16 = 0
    ) -> ByteBuffer {
        var payload = ByteBufferAllocator().buffer(capacity: 12)
        payload.writeInteger(UInt8(0x00))
        payload.writeInteger(statementID, endianness: .little)
        payload.writeInteger(numColumns, endianness: .little)
        payload.writeInteger(numParams, endianness: .little)
        payload.writeInteger(UInt8(0x00))
        payload.writeInteger(warningCount, endianness: .little)
        let bytes = payload.readBytes(length: payload.readableBytes) ?? []
        return makePacketBuffer(sequenceID: sequenceID, payload: bytes)
    }

    private static func makeCommandPhaseConnection() throws -> (EmbeddedChannel, MySQLConnection) {
        let logger = Logger(label: "test.mysql-nio.lifecycle")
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
        let connection = MySQLConnection(channel: channel, logger: logger)
        return (channel, connection)
    }

    private static func readOutboundCommandByte(from channel: EmbeddedChannel) throws -> UInt8? {
        guard var buffer = try channel.readOutbound(as: ByteBuffer.self) else {
            return nil
        }
        guard buffer.readableBytes >= 5 else { return nil }
        buffer.moveReaderIndex(forwardBy: 4)
        return buffer.readInteger(as: UInt8.self)
    }

    @Test("Abrupt channel close/EOF after COM_STMT_PREPARE_OK fails cleanly without Statement not closed assert")
    func channelInactiveAfterPrepareOKFailsWithoutStatementAssertion() throws {
        let (channel, connection) = try Self.makeCommandPhaseConnection()
        defer { _ = try? channel.finish() }

        let future = connection.query("SELECT ? AS v", [.init(int: 1)])
        #expect(try Self.readOutboundCommandByte(from: channel) == 0x16) // COM_STMT_PREPARE

        try channel.writeInbound(Self.makePrepareOKBuffer(statementID: 42, numColumns: 1, numParams: 1))
        #expect(try Self.readOutboundCommandByte(from: channel) == 0x17) // COM_STMT_EXECUTE

        // Simulate abrupt server EOF / socket close while statementID == 42 is still open.
        _ = try channel.finish()

        do {
            _ = try future.wait()
            Issue.record("Expected query to fail with MySQLError.closed")
        } catch let error as MySQLError {
            #expect(error == .closed)
        }
    }

    @Test("Transport errorCaught after COM_STMT_PREPARE_OK fails cleanly without Statement not closed assert")
    func errorCaughtAfterPrepareOKFailsWithoutStatementAssertion() throws {
        let (channel, connection) = try Self.makeCommandPhaseConnection()
        defer { _ = try? channel.finish() }

        let future = connection.query("SELECT ? AS v", [.init(int: 1)])
        #expect(try Self.readOutboundCommandByte(from: channel) == 0x16)

        try channel.writeInbound(Self.makePrepareOKBuffer(statementID: 42, numColumns: 1, numParams: 1))
        #expect(try Self.readOutboundCommandByte(from: channel) == 0x17)

        let transportError = IOError(errnoCode: ECONNRESET, reason: "connection reset by peer")
        channel.pipeline.fireErrorCaught(transportError)

        do {
            _ = try future.wait()
            Issue.record("Expected query to fail with IOError")
        } catch let error as IOError {
            #expect(error.errnoCode == ECONNRESET)
        }
    }

    @Test("Protocol/decode error thrown from handle() after COM_STMT_PREPARE_OK fails cleanly without assert")
    func decodeProtocolErrorInHandleAfterPrepareOKFailsWithoutStatementAssertion() throws {
        let (channel, connection) = try Self.makeCommandPhaseConnection()
        defer { _ = try? channel.finish() }

        let future = connection.query("SELECT 1", [])
        #expect(try Self.readOutboundCommandByte(from: channel) == 0x16)

        // numColumns == 0, numParams == 0 moves MySQLQueryCommand to .executeColumnCount with statementID = 42.
        try channel.writeInbound(Self.makePrepareOKBuffer(statementID: 42, numColumns: 0, numParams: 0))
        #expect(try Self.readOutboundCommandByte(from: channel) == 0x17)

        // Feed empty payload in .executeColumnCount to trigger MySQLError.protocolError inside handle().
        try channel.writeInbound(Self.makePacketBuffer(sequenceID: 2, payload: []))

        do {
            _ = try future.wait()
            Issue.record("Expected query to fail with MySQLError.protocolError")
        } catch let error as MySQLError {
            #expect(error == .protocolError)
        }
    }

    @Test("Truncated ERR_Packet after COM_STMT_PREPARE_OK fails cleanly without Statement not closed assert")
    func truncatedErrorPacketAfterPrepareOKFailsWithoutStatementAssertion() throws {
        let (channel, connection) = try Self.makeCommandPhaseConnection()
        defer { _ = try? channel.finish() }

        let future = connection.query("SELECT ? AS v", [.init(int: 1)])
        #expect(try Self.readOutboundCommandByte(from: channel) == 0x16)

        try channel.writeInbound(Self.makePrepareOKBuffer(statementID: 42, numColumns: 1, numParams: 1))
        #expect(try Self.readOutboundCommandByte(from: channel) == 0x17)

        // Feed truncated ERR packet (header 0xFF with no error code) so ERR_Packet.decode throws before statementID = nil.
        try channel.writeInbound(Self.makePacketBuffer(sequenceID: 2, payload: [0xFF]))

        do {
            _ = try future.wait()
            Issue.record("Expected query to fail on truncated ERR_Packet")
        } catch {
            // Expected decode/protocol error.
        }
    }

    @Test("Active and queued parameterized queries both clean up on channelInactive without assert")
    func queuedSecondCommandAlsoCleanedUpOnChannelInactive() throws {
        let (channel, connection) = try Self.makeCommandPhaseConnection()
        defer { _ = try? channel.finish() }

        let first = connection.query("SELECT ? AS first_val", [.init(int: 1)])
        let second = connection.query("SELECT ? AS second_val", [.init(int: 2)])
        #expect(try Self.readOutboundCommandByte(from: channel) == 0x16)

        try channel.writeInbound(Self.makePrepareOKBuffer(statementID: 99, numColumns: 1, numParams: 1))
        #expect(try Self.readOutboundCommandByte(from: channel) == 0x17)

        _ = try channel.finish()

        for future in [first, second] {
            do {
                _ = try future.wait()
                Issue.record("Expected query to fail with MySQLError.closed")
            } catch let error as MySQLError {
                #expect(error == .closed)
            }
        }
    }

    private static let mysqlV10GreetingBytes: [UInt8] = {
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

        let length = payload.count
        var packet: [UInt8] = [
            UInt8(length & 0xff),
            UInt8((length >> 8) & 0xff),
            UInt8((length >> 16) & 0xff),
            0x00,
        ]
        packet.append(contentsOf: payload)
        return packet
    }()

    /// Minimal real loopback POSIX TCP server that accepts one connection, runs `onAccept`,
    /// and closes cleanly (TCP FIN/EOF) so SwiftNIO fires `channelInactive` without `errorCaught`.
    private static func withLoopbackTCPServer(
        onAccept: @escaping @Sendable (Int32) -> Void,
        body: (Int) throws -> Void
    ) throws {
        let listenFD = Darwin.socket(AF_INET, SOCK_STREAM, 0)
        guard listenFD >= 0 else { throw POSIXError(.EIO) }
        defer { Darwin.close(listenFD) }

        var yes: Int32 = 1
        _ = Darwin.setsockopt(listenFD, SOL_SOCKET, SO_REUSEADDR, &yes, socklen_t(MemoryLayout<Int32>.size))

        var addr = sockaddr_in()
        addr.sin_len = UInt8(MemoryLayout<sockaddr_in>.size)
        addr.sin_family = sa_family_t(AF_INET)
        addr.sin_port = 0
        addr.sin_addr = in_addr(s_addr: inet_addr("127.0.0.1"))
        let bound = withUnsafePointer(to: &addr) { ptr in
            ptr.withMemoryRebound(to: sockaddr.self, capacity: 1) {
                Darwin.bind(listenFD, $0, socklen_t(MemoryLayout<sockaddr_in>.size))
            }
        }
        guard bound == 0, Darwin.listen(listenFD, 8) == 0 else { throw POSIXError(.EIO) }

        var assigned = sockaddr_in()
        var len = socklen_t(MemoryLayout<sockaddr_in>.size)
        _ = withUnsafeMutablePointer(to: &assigned) { ptr in
            ptr.withMemoryRebound(to: sockaddr.self, capacity: 1) {
                Darwin.getsockname(listenFD, $0, &len)
            }
        }
        let port = Int(UInt16(bigEndian: assigned.sin_port))

        let done = DispatchSemaphore(value: 0)
        DispatchQueue.global(qos: .userInitiated).async {
            defer { done.signal() }
            let clientFD = Darwin.accept(listenFD, nil, nil)
            guard clientFD >= 0 else { return }
            defer {
                _ = Darwin.shutdown(clientFD, SHUT_RDWR)
                Darwin.close(clientFD)
            }
            onAccept(clientFD)
        }

        try body(port)
        _ = Darwin.shutdown(listenFD, SHUT_RDWR)
        _ = done.wait(timeout: .now() + 5)
    }

    @Test("Clean TCP EOF during MySQL handshake fails connect cleanly without leaking done promise")
    func cleanEOFDuringHandshakeFailsConnectWithoutPromiseLeak() throws {
        let group = MultiThreadedEventLoopGroup(numberOfThreads: 1)
        defer { try? group.syncShutdownGracefully() }

        try Self.withLoopbackTCPServer(onAccept: { _ in
            // Immediately close cleanly (TCP FIN/EOF) without sending a MySQL greeting packet.
        }) { port in
            let address = try SocketAddress(ipAddress: "127.0.0.1", port: port)
            let future = MySQLConnection.connect(
                to: address,
                username: "root",
                database: "test",
                password: "",
                tlsConfiguration: nil,
                on: group.next()
            )
            do {
                let conn = try future.wait()
                _ = try? conn.close().wait()
                Issue.record("Expected connect to fail on clean EOF during handshake")
            } catch let error as MySQLError {
                #expect(error == .closed)
            }
        }
    }

    @Test("Clean TCP EOF during MySQL authentication fails connect cleanly without leaking done promise")
    func cleanEOFDuringAuthenticationFailsConnectWithoutPromiseLeak() throws {
        let group = MultiThreadedEventLoopGroup(numberOfThreads: 1)
        defer { try? group.syncShutdownGracefully() }

        let greeting = Self.mysqlV10GreetingBytes
        try Self.withLoopbackTCPServer(onAccept: { clientFD in
            greeting.withUnsafeBytes { raw in
                if let base = raw.baseAddress {
                    _ = Darwin.send(clientFD, base, raw.count, 0)
                }
            }
            // Wait for client's HandshakeResponse41 so client enters `.authenticating`, then send clean EOF.
            var buf = [UInt8](repeating: 0, count: 1024)
            _ = Darwin.recv(clientFD, &buf, buf.count, 0)
        }) { port in
            let address = try SocketAddress(ipAddress: "127.0.0.1", port: port)
            let future = MySQLConnection.connect(
                to: address,
                username: "root",
                database: "test",
                password: "",
                tlsConfiguration: nil,
                on: group.next()
            )
            do {
                let conn = try future.wait()
                _ = try? conn.close().wait()
                Issue.record("Expected connect to fail on clean EOF during authentication")
            } catch let error as MySQLError {
                #expect(error == .closed)
            }
        }
    }

    @Test("Off-loop MySQLConnection.send racing with channel close fails cleanly without leaking promise")
    func offLoopSendRacingWithChannelCloseFailsWithoutPromiseLeak() throws {
        let group = MultiThreadedEventLoopGroup(numberOfThreads: 1)
        defer { try? group.syncShutdownGracefully() }

        let serverHold = DispatchSemaphore(value: 0)
        defer { serverHold.signal() }

        try Self.withLoopbackTCPServer(onAccept: { _ in
            _ = serverHold.wait(timeout: .now() + 5)
        }) { port in
            let eventLoop = group.next()
            let logger = Logger(label: "test.mysql-nio.offloop-send")

            let channel = try ClientBootstrap(group: eventLoop)
                .channelInitializer { channel in
                    channel.eventLoop.makeCompletedFuture {
                        let sequence = MySQLPacketSequence()
                        let handler = MySQLConnectionHandler(
                            logger: logger,
                            state: .commandPhase,
                            sequence: sequence
                        )
                        handler.serverCapabilities = .clientDefault
                        try channel.pipeline.syncOperations.addHandlers([
                            ByteToMessageHandler(MySQLPacketDecoder(sequence: sequence, logger: logger)),
                            MessageToByteHandler(MySQLPacketEncoder(sequence: sequence, logger: logger)),
                            handler,
                        ])
                    }
                }
                .connect(host: "127.0.0.1", port: port)
                .wait()
            let connection = MySQLConnection(channel: channel, logger: logger)

            // Deterministically reproduce the off-loop `send()` vs `close()` race:
            // Block the single EventLoop thread, verify `channel.isActive == true` from off-loop,
            // enqueue `channel.close()` first, then call `connection.send(...)` off-loop so its
            // `channel.write(c)` runs on the EventLoop immediately after the channel has closed.
            let loopEntered = DispatchSemaphore(value: 0)
            let releaseLoop = DispatchSemaphore(value: 0)
            eventLoop.execute {
                loopEntered.signal()
                _ = releaseLoop.wait(timeout: .now() + 5)
                channel.close(mode: .all, promise: nil)
            }
            #expect(loopEntered.wait(timeout: .now() + 5) == .success)
            #expect(channel.isActive)

            let sendFuture = connection.simpleQuery("SELECT 1")
            releaseLoop.signal()

            do {
                _ = try sendFuture.wait()
                Issue.record("Expected off-loop send racing with close to fail")
            } catch {
                // Expected ChannelError.ioOnClosedChannel or MySQLError.closed without leaking promise.
            }
            // Drain one more tick on the EventLoop so any destroyed UnderlyingTask closures deallocate.
            serverHold.signal()
            try eventLoop.submit {}.wait()
        }
    }

    @Test("Abandoned connect future on clean TCP EOF during handshake does not crash in EventLoopFuture.deinit")
    func abandonedConnectFutureOnCleanEOFDoesNotLeakPromise() throws {
        let group = MultiThreadedEventLoopGroup(numberOfThreads: 1)
        defer { try? group.syncShutdownGracefully() }

        let accepted = DispatchSemaphore(value: 0)
        let closeClient = DispatchSemaphore(value: 0)

        try Self.withLoopbackTCPServer(onAccept: { _ in
            accepted.signal()
            _ = closeClient.wait(timeout: .now() + 5)
            // Exits and performs clean shutdown(SHUT_RDWR) + close() (TCP FIN/EOF).
        }) { port in
            let eventLoop = group.next()
            let address = try SocketAddress(ipAddress: "127.0.0.1", port: port)
            weak var weakFuture: EventLoopFuture<MySQLConnection>?
            do {
                let f = MySQLConnection.connect(
                    to: address,
                    username: "root",
                    database: "test",
                    password: "",
                    tlsConfiguration: nil,
                    on: eventLoop
                )
                weakFuture = f
            }
            #expect(accepted.wait(timeout: .now() + 5) == .success)
            // Ensure bootstrap.connect completes and installs MySQLConnectionHandler before clean EOF.
            Thread.sleep(forTimeInterval: 0.05)
            closeClient.signal()

            // Give the EventLoop time to receive EOF, fire channelInactive, run removeHandlers,
            // and destroy UnderlyingTask closures on runOneLoopTick.
            Thread.sleep(forTimeInterval: 0.25)
            try eventLoop.submit {}.wait()
            #expect(weakFuture == nil, "Abandoned connect future should complete and deallocate cleanly after EOF")
        }
    }

    @Test("MySQLConnectionHandler removed during handshake fails done promise cleanly")
    func handshakeHandlerRemovedFailsDonePromise() throws {
        let channel = EmbeddedChannel()
        var done: EventLoopPromise<Void>? = channel.eventLoop.makePromise(of: Void.self)
        let doneFuture = done!.futureResult
        let sequence = MySQLPacketSequence()
        let handler = MySQLConnectionHandler(
            logger: Logger(label: "test.mysql-nio.handshake-eof"),
            state: .handshake(.init(
                username: "root",
                database: "test",
                password: "",
                tlsConfiguration: nil,
                enforceTLS: false,
                serverHostname: nil,
                done: done!
            )),
            sequence: sequence
        )
        done = nil
        try channel.pipeline.syncOperations.addHandler(handler)
        let addr = try SocketAddress(ipAddress: "127.0.0.1", port: 3306)
        try channel.connect(to: addr).wait()
        _ = try channel.finish()
        // If handlerRemoved/channelInactive failed `done`, wait() returns immediately with MySQLError.closed.
        do {
            try doneFuture.wait()
            Issue.record("Expected handshake done promise to fail with MySQLError.closed")
        } catch let error as MySQLError {
            #expect(error == .closed)
        }
    }

    @Test("MySQLConnectionHandler removed during handshake without external future reference does not leak done promise")
    func handshakeHandlerRemovedWithoutExternalRefDoesNotLeakDonePromise() throws {
        let channel = EmbeddedChannel()
        let sequence = MySQLPacketSequence()
        do {
            let done = channel.eventLoop.makePromise(of: Void.self)
            let handler = MySQLConnectionHandler(
                logger: Logger(label: "test.mysql-nio.handshake-eof-noref"),
                state: .handshake(.init(
                    username: "root",
                    database: "test",
                    password: "",
                    tlsConfiguration: nil,
                    enforceTLS: false,
                    serverHostname: nil,
                    done: done
                )),
                sequence: sequence
            )
            try channel.pipeline.syncOperations.addHandler(handler)
        }
        let addr = try SocketAddress(ipAddress: "127.0.0.1", port: 3306)
        try channel.connect(to: addr).wait()
        _ = try channel.finish()
    }

    private final class FailingWriteHandler: ChannelOutboundHandler {
        typealias OutboundIn = NIOAny
        typealias OutboundOut = NIOAny

        func write(context: ChannelHandlerContext, data: NIOAny, promise: EventLoopPromise<Void>?) {
            promise?.fail(ChannelError.ioOnClosedChannel)
        }
    }

    @Test("Failed channel.write in MySQLConnection.send fails cleanly without leaking promise")
    func failedChannelWriteInSendDoesNotLeakPromise() throws {
        let channel = EmbeddedChannel()
        try channel.pipeline.syncOperations.addHandler(FailingWriteHandler())
        let addr = try SocketAddress(ipAddress: "127.0.0.1", port: 3306)
        try channel.connect(to: addr).wait()

        let connection = MySQLConnection(channel: channel, logger: Logger(label: "test.mysql-nio.write-fail"))
        defer { _ = try? channel.finish() }
        let future = connection.simpleQuery("SELECT 1")
        do {
            _ = try future.wait()
            Issue.record("Expected send to fail with ChannelError.ioOnClosedChannel")
        } catch let error as ChannelError {
            #expect(error == .ioOnClosedChannel)
        }
    }
}
