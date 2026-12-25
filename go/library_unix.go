//go:build unix

package vialite

import (
	"os/signal"
	"syscall"

	"github.com/ebitengine/purego"
)

// ignoreBrokenPipeSignal keeps a closed player connection from ending the
// process: the runtime's own threads write to those sockets, and Go kills the
// process when a SIGPIPE lands on a thread it did not start. This applies to the
// whole process; the writes themselves still fail with EPIPE.
func ignoreBrokenPipeSignal() {
	signal.Ignore(syscall.SIGPIPE)
}

func loadNativeSymbols(path string) (*nativeSymbols, error) {
	lib, err := purego.Dlopen(path, purego.RTLD_NOW|purego.RTLD_GLOBAL)
	if err != nil {
		return nil, err
	}
	s := &nativeSymbols{}
	purego.RegisterLibFunc(&s.createIsolate, lib, "graal_create_isolate")
	purego.RegisterLibFunc(&s.attachThread, lib, "graal_attach_thread")
	purego.RegisterLibFunc(&s.detachThread, lib, "graal_detach_thread")
	purego.RegisterLibFunc(&s.tearDownIsolate, lib, "graal_tear_down_isolate")
	purego.RegisterLibFunc(&s.init, lib, "vialite_init")
	purego.RegisterLibFunc(&s.run, lib, "vialite_run")
	purego.RegisterLibFunc(&s.shutdown, lib, "vialite_shutdown")
	purego.RegisterLibFunc(&s.status, lib, "vialite_status")
	purego.RegisterLibFunc(&s.backendAddress, lib, "vialite_backend_address")
	purego.RegisterLibFunc(&s.addBackend, lib, "vialite_add_backend")
	purego.RegisterLibFunc(&s.removeBackend, lib, "vialite_remove_backend")
	return s, nil
}
