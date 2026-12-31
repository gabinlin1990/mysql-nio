import NIOCore

extension MySQLDatabase {
    /// Sends `COM_PING` and completes when the server answers `OK_Packet`.
    ///
    /// Fails with `MySQLError.server` if the server replied with an `ERR_Packet`,
    /// `MySQLError.protocolError` for any other reply, and `MySQLError.closed` when the
    /// connection is closed (or closes) while the ping is in flight.
    public func ping() -> EventLoopFuture<Void> {
        self.send(MySQLPingCommand(), logger: self.logger)
    }
}

private final class MySQLPingCommand: MySQLCommand, @unchecked Sendable { // state lives on the channel's event loop
    enum State {
        case ready
        case done
    }

    var state: State = .ready

    func activate(capabilities: MySQLProtocol.CapabilityFlags) throws -> MySQLCommandState {
        guard case .ready = self.state else {
            throw MySQLError.protocolError
        }
        return try .response([
            .encode(MySQLProtocol.COM_PING(), capabilities: capabilities)
        ])
    }

    func handle(packet: inout MySQLPacket, capabilities: MySQLProtocol.CapabilityFlags) throws -> MySQLCommandState {
        guard case .ready = self.state else {
            throw MySQLError.protocolError
        }
        self.state = .done
        guard !packet.isError else {
            let errorPacket = try packet.decode(MySQLProtocol.ERR_Packet.self, capabilities: capabilities)
            throw MySQLError.server(errorPacket)
        }
        guard packet.isOK else {
            throw MySQLError.protocolError
        }
        // Decode the OK packet so a malformed one is reported, not swallowed.
        _ = try packet.decode(MySQLProtocol.OK_Packet.self, capabilities: capabilities)
        return .done
    }
}
