package engine

type BlockManager interface {
	ReadBlock(path string, block uint64) ([]byte, error)
	WriteBlock(path string, block uint64, data []byte) error
}