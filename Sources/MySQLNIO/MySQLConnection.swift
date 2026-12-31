import NIOCore
import Logging
import NIOSSL
import NIOPosix

public final class MySQLConnection: MySQLDatabase, Sendable {
    public static func connect(
        to socketAddress: SocketAddress,
        username: String,
        database: String,
        password: String? = nil,
        tlsConfiguration: TLSConfiguration? = .makeClientConfiguration(),
        serverHostname: String? = nil,
        maximumPacketSize: Int = MySQLPacketDecoder.defaultMaximumPacketSize,
        characterSet: MySQLProtocol.CharacterSet = .utf8mb4,
        logger: Logger = .init(label: "codes.vapor.mysql"),
        on eventLoop: any EventLoop
    ) -> EventLoopFuture<MySQLConnection> {
      self.connect(to: socketAddress, username: username, database: database, password: password, tlsConfiguration: tlsConfiguration, enforceTLS: false, serverHostname: serverHostname, maximumPacketSize: maximumPacketSize, characterSet: characterSet, logger: logger, on: eventLoop)
    }

    public static func connect(
        to socketAddress: SocketAddress,
        username: String,
        database: String,
        password: String? = nil,
        tlsConfiguration: TLSConfiguration? = .makeClientConfiguration(),
        enforceTLS: Bool,
        serverHostname: String? = nil,
        maximumPacketSize: Int = MySQLPacketDecoder.defaultMaximumPacketSize,
        characterSet: MySQLProtocol.CharacterSet = .utf8mb4,
        logger: Logger = .init(label: "codes.vapor.mysql"),
        on eventLoop: any EventLoop
    ) -> EventLoopFuture<MySQLConnection> {
        // `characterSet` is the one-byte collation id the connection handshake announces
        // (SSLRequest and HandshakeResponse41). It decides how the server interprets and
        // sends string data on this connection. Default: 255 = utf8mb4_0900_ai_ci.
        let sequence = MySQLPacketSequence()
        let done = eventLoop.makePromise(of: Void.self)

        let bootstrap = ClientBootstrap(group: eventLoop)
            .channelOption(ChannelOptions.socket(SocketOptionLevel(SOL_SOCKET), SO_REUSEADDR), value: 1)
            // Install the handlers from the channel initializer, not from a flatMap on the connect future:
            // with autoRead on, the server's greeting can arrive before that flatMap runs and would be dropped.
            .channelInitializer { channel in
                done.futureResult.whenFailure { _ in
                    channel.close(mode: .all, promise: nil)
                }
                return channel.eventLoop.makeCompletedFuture {
                    do {
                        try channel.pipeline.syncOperations.addHandlers([
                        ByteToMessageHandler(MySQLPacketDecoder(
                            sequence: sequence,
                            logger: logger,
                            maximumPacketSize: maximumPacketSize
                        )),
                        MessageToByteHandler(MySQLPacketEncoder(
                            sequence: sequence,
                            logger: logger
                        )),
                        MySQLConnectionHandler(logger: logger, state: .handshake(.init(
                            username: username,
                            database: database,
                            password: password,
                            tlsConfiguration: tlsConfiguration,
                            enforceTLS: enforceTLS,
                            serverHostname: serverHostname,
                            characterSet: characterSet,
                            done: done
                        )), sequence: sequence),
                        ErrorHandler()
                        ], position: .last)
                    } catch {
                        // The handshake promise must not be left unfulfilled if the pipeline could not be built.
                        done.fail(error)
                        throw error
                    }
                }
            }

        logger.debug("Opening new connection to \(socketAddress)")

        return bootstrap.connect(to: socketAddress).flatMap { channel in
            return done.futureResult.map { MySQLConnection(channel: channel, logger: logger) }
        }
    }
    
    public let channel: any Channel
    
    public var eventLoop: any EventLoop {
        self.channel.eventLoop
    }
    
    public let logger: Logger
    
    public var isClosed: Bool {
        !self.channel.isActive
    }
    
    internal init(channel: any Channel, logger: Logger) {
        self.channel = channel
        self.logger = logger
    }
    
    public func close() -> EventLoopFuture<Void> {
        guard self.channel.isActive else {
            return self.channel.eventLoop.makeSucceededFuture(())
        }
        return self.channel.close(mode: .all)
    }
    
    public func send(_ command: any MySQLCommand, logger: Logger) -> EventLoopFuture<Void> {
        guard self.channel.isActive else {
            return self.channel.eventLoop.makeFailedFuture(MySQLError.closed)
        }

        let promise = self.eventLoop.makePromise(of: Void.self)
        
        let c = MySQLCommandContext(
            handler: command,
            promise: promise
        )
        let writeFuture = self.channel.write(c)
        writeFuture.whenFailure { error in
            // The write failed (e.g. the channel closed between the isActive check and the write reaching
            // the handler): fail the command's promise instead of leaving it unfulfilled forever (#141).
            c.handler.cancel()
            c.promise.fail(error)
        }
        return writeFuture.flatMap { promise.futureResult }
    }
    
    public func withConnection<T>(_ closure: @escaping (MySQLConnection) -> EventLoopFuture<T>) -> EventLoopFuture<T> {
        closure(self)
    }
    
    deinit {
        assert(!self.channel.isActive, "MySQLConnection not closed before deinit.")
    }
}

final class ErrorHandler: ChannelInboundHandler {
    typealias InboundIn = Never
    
    init() { }
    
    func errorCaught(context: ChannelHandlerContext, error: any Error) {
        assertionFailure("uncaught error: \(error)")
    }
}
