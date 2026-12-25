//go:build !unix && !windows

package vialite

func ignoreBrokenPipeSignal() {}

func loadNativeSymbols(string) (*nativeSymbols, error) {
	return nil, ErrUnsupportedEmbeddedMode
}
