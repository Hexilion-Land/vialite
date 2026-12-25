package vialite

import (
	"context"
	"runtime"
	"sync"
	"sync/atomic"
	"unsafe"
)

type embeddedRunner struct {
	healthy  atomic.Bool
	backends map[string]string

	mu           sync.Mutex
	symbols      *nativeSymbols
	thread       unsafe.Pointer
	calls        chan<- func(thread unsafe.Pointer)
	callsStopped <-chan struct{}
}

func (r *embeddedRunner) run(ctx context.Context, s *Server) error {
	// The isolate thread returned by graal_create_isolate is only valid on the
	// OS thread that created it; using it from another one crashes the process.
	// Stay on this OS thread until the isolate is torn down, and make every call
	// except the blocking vialite_run here (see onRuntimeThread).
	runtime.LockOSThread()
	defer runtime.UnlockOSThread()
	ignoreBrokenPipeSignal()

	lib, err := locateLibrary(ctx, s.opts)
	if err != nil {
		return err
	}
	symbols, err := loadNativeSymbols(lib)
	if err != nil {
		return err
	}
	var isolate unsafe.Pointer
	var thread unsafe.Pointer
	if code := symbols.createIsolate(nil, &isolate, &thread); code != 0 {
		return nativeExitError{op: "create_isolate", code: code}
	}
	defer func() { _ = symbols.tearDownIsolate(thread) }()
	config, err := s.opts.nativeConfigJSON()
	if err != nil {
		return err
	}
	if code := symbols.init(thread, string(config)); code != 0 {
		return nativeExitError{op: "init", code: code}
	}
	r.backends = make(map[string]string, len(s.opts.Backends)*2)
	for _, backend := range s.opts.Backends {
		addr := symbols.backendAddress(thread, backend.Name)
		if addr == "" {
			return ErrBackendNotFound
		}
		storeBackendAddress(r.backends, backend.Name, addr)
	}
	calls := make(chan func(thread unsafe.Pointer))
	callsStopped := make(chan struct{})
	r.mu.Lock()
	r.symbols = symbols
	r.thread = thread
	r.calls = calls
	r.callsStopped = callsStopped
	r.mu.Unlock()
	r.healthy.Store(true)
	s.markReady(nil)
	defer func() {
		r.mu.Lock()
		r.symbols = nil
		r.thread = nil
		r.calls = nil
		r.callsStopped = nil
		r.backends = nil
		r.mu.Unlock()
		r.healthy.Store(false)
	}()

	return r.runNative(ctx, symbols, isolate, thread, calls, callsStopped)
}

// onRuntimeThread runs call on the OS thread that created the isolate, which
// runNative serves. Go moves goroutines between OS threads, so callers cannot
// use the isolate thread themselves; attaching each caller's thread instead
// would grow the runtime, which keeps memory for every thread that ever attached.
// It returns ErrNotStarted once the runtime is stopping.
func (r *embeddedRunner) onRuntimeThread(call func(thread unsafe.Pointer)) error {
	called := make(chan struct{})
	select {
	case r.calls <- func(thread unsafe.Pointer) {
		call(thread)
		close(called)
	}:
		<-called
		return nil
	case <-r.callsStopped:
		return ErrNotStarted
	}
}

func (r *embeddedRunner) isHealthy() bool {
	return r.healthy.Load()
}

func (r *embeddedRunner) backendAddress(name string) (string, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	addr, ok := r.backends[name]
	if !ok {
		addr, ok = r.backends[backendLookupName(name)]
	}
	if !ok {
		return "", ErrBackendNotFound
	}
	return addr, nil
}

func (r *embeddedRunner) addBackend(ctx context.Context, backend Backend) (string, error) {
	if ctx != nil {
		select {
		case <-ctx.Done():
			return "", ctx.Err()
		default:
		}
	}
	data, err := nativeBackendConfigJSON(backend, "")
	if err != nil {
		return "", err
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.symbols == nil || r.thread == nil || !r.healthy.Load() {
		return "", ErrNotStarted
	}
	key := backendLookupName(backend.Name)
	if _, ok := r.backends[key]; ok {
		return "", ErrDuplicateBackend
	}
	var addr string
	if err := r.onRuntimeThread(func(thread unsafe.Pointer) {
		addr = r.symbols.addBackend(thread, string(data))
	}); err != nil {
		return "", err
	}
	if addr == "" {
		return "", ErrBackendNotFound
	}
	if r.backends == nil {
		r.backends = make(map[string]string)
	}
	storeBackendAddress(r.backends, backend.Name, addr)
	return addr, nil
}

func (r *embeddedRunner) removeBackend(ctx context.Context, name string) error {
	if ctx != nil {
		select {
		case <-ctx.Done():
			return ctx.Err()
		default:
		}
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.symbols == nil || r.thread == nil || !r.healthy.Load() {
		return ErrNotStarted
	}
	key := backendLookupName(name)
	if _, ok := r.backends[key]; !ok {
		return ErrBackendNotFound
	}
	var code int
	if err := r.onRuntimeThread(func(thread unsafe.Pointer) {
		code = r.symbols.removeBackend(thread, name)
	}); err != nil {
		return err
	}
	if code != 0 {
		return ErrBackendNotFound
	}
	for alias := range r.backends {
		if backendLookupName(alias) == key {
			delete(r.backends, alias)
		}
	}
	return nil
}

// runNative blocks one OS thread in vialite_run and serves calls on the current
// one, which must be the OS thread that created the isolate. It closes
// callsStopped as soon as it stops serving, before waiting for the runtime to
// stop: a caller left waiting would hold r.mu and block address lookups too.
func (r *embeddedRunner) runNative(
	ctx context.Context,
	symbols *nativeSymbols,
	isolate, thread unsafe.Pointer,
	calls <-chan func(thread unsafe.Pointer),
	callsStopped chan<- struct{},
) error {
	done := make(chan error, 1)
	go func() { done <- runAttached(symbols, isolate) }()

	for {
		select {
		case err := <-done:
			close(callsStopped)
			return err
		case call := <-calls:
			call(thread)
		case <-ctx.Done():
			close(callsStopped)
			_ = symbols.shutdown(thread)
			return <-done
		}
	}
}

// runAttached runs vialite_run on its own OS thread, attached to the isolate for
// as long as the call lasts. It detaches before returning, so the isolate is
// never torn down while this thread is still attached.
func runAttached(symbols *nativeSymbols, isolate unsafe.Pointer) error {
	runtime.LockOSThread()
	defer runtime.UnlockOSThread()
	var thread unsafe.Pointer
	if code := symbols.attachThread(isolate, &thread); code != 0 {
		return nativeExitError{op: "attach_thread", code: code}
	}
	defer func() { _ = symbols.detachThread(thread) }()
	if code := symbols.run(thread); code != 0 {
		return nativeExitError{op: "run", code: code}
	}
	return nil
}
