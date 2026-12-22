package exec

// Run is the single writer of state. It takes the next command, calls Apply,
// and sends the reply. It does no disk or network I/O.
//
// gRPC handlers produce commands today. A later sequencer should take over
// that producer role — either by writing this channel, or by calling Apply
// on a sequenced log — without changing Apply.
func Run(state *State, cmds <-chan Command) {
	for cmd := range cmds {
		res := Apply(state, cmd)
		if cmd.Reply != nil {
			cmd.Reply <- res
		}
	}
}
