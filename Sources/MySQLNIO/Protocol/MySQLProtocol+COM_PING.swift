extension MySQLProtocol {
    /// 14.6.13 `COM_PING`
    ///
    /// `COM_PING` asks the server to check that the connection is alive. The server answers
    /// with an `OK_Packet` (or an `ERR_Packet` if it refuses).
    ///
    /// https://dev.mysql.com/doc/dev/mysql-server/latest/page_protocol_com_ping.html
    public struct COM_PING: MySQLPacketEncodable {
        /// Creates a new `COM_PING` packet.
        public init() { }

        /// `MySQLPacketEncodable` conformance.
        public func encode(to packet: inout MySQLPacket, capabilities: MySQLProtocol.CapabilityFlags) throws {
            /// command_id (1) -- 0x0E COM_PING
            packet.payload.writeInteger(0x0E, as: UInt8.self)
        }
    }
}
