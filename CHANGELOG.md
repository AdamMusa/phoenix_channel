## [1.0.1] - 11-23-2025

### Added

- Initial release of phoenix_channel package
- WebSocket connection management with `Socket` class
- Channel join/leave functionality with `Channel` class
- Automatic heartbeat mechanism to maintain connection
- Message reference tracking for reliable message delivery
- Event-based API with callbacks for socket and channel state changes
- Automatic reconnection support with configurable retry attempts
- Type-safe message handling following Phoenix Channels V2 protocol
- Support for custom connection parameters and headers
- Callback system for socket state changes, errors, and messages
- Channel event listeners for custom events
- Support for channel join/leave callbacks
