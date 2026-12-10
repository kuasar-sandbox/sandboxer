package memorycheckpoint

// LiveHolderIdentity exists only to decode completed legacy owner records.
type LiveHolderIdentity struct {
	Generation string                  `json:"generation"`
	PID        int                     `json:"pid"`
	StartTime  uint64                  `json:"start_time"`
	Directory  HolderDirectoryIdentity `json:"directory"`
	SocketPath string                  `json:"socket_path"`
	Scope      string                  `json:"scope"`
}
