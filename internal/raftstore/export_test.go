package raftstore

// SetAfterFence makes ReadAt call fn between its fence and its read
// transaction; nil stops it.
func (n *Node) SetAfterFence(fn func()) {
	if fn == nil {
		n.afterFence.Store(nil)
		return
	}
	n.afterFence.Store(&fn)
}
