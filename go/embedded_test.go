package vialite

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"
	"unsafe"
)

func TestEmbeddedRunNativeWaitsForRunAfterShutdown(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	runCanExit := make(chan struct{})
	runExited := atomic.Bool{}
	shutdownCalled := atomic.Bool{}
	symbols := &nativeSymbols{
		attachThread: func(unsafe.Pointer, *unsafe.Pointer) int { return 0 },
		detachThread: func(unsafe.Pointer) int { return 0 },
		run: func(unsafe.Pointer) int {
			<-runCanExit
			runExited.Store(true)
			return 0
		},
		shutdown: func(unsafe.Pointer) int {
			shutdownCalled.Store(true)
			return 0
		},
	}

	done := make(chan error, 1)
	go func() { done <- (&embeddedRunner{}).runNative(ctx, symbols, nil, nil, nil, make(chan struct{})) }()
	cancel()

	select {
	case err := <-done:
		t.Fatalf("runNative returned before native run exited: %v", err)
	case <-time.After(25 * time.Millisecond):
	}
	if !shutdownCalled.Load() {
		t.Fatal("shutdown was not called")
	}
	close(runCanExit)

	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("runNative returned %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("runNative did not return")
	}
	if !runExited.Load() {
		t.Fatal("runNative returned before native run exited")
	}
}

func TestEmbeddedRunnerAddsAndRemovesDynamicBackend(t *testing.T) {
	addedJSON := ""
	removedName := ""
	thread := new(byte)
	calls := make(chan func(unsafe.Pointer))
	defer close(calls)
	go func() {
		for call := range calls {
			call(unsafe.Pointer(thread))
		}
	}()
	r := &embeddedRunner{
		backends: map[string]string{},
		thread:   unsafe.Pointer(thread),
		calls:    calls,
		symbols: &nativeSymbols{
			addBackend: func(_ unsafe.Pointer, backendJSON string) string {
				addedJSON = backendJSON
				return "127.0.0.1:41000"
			},
			removeBackend: func(_ unsafe.Pointer, name string) int {
				removedName = name
				return 0
			},
		},
	}
	r.healthy.Store(true)

	backend, err := normalizeBackend(Backend{Name: "Session-1", Address: "127.0.0.1:25566"})
	if err != nil {
		t.Fatalf("normalizeBackend: %v", err)
	}
	addr, err := r.addBackend(context.Background(), backend)
	if err != nil {
		t.Fatalf("addBackend: %v", err)
	}
	if addr != "127.0.0.1:41000" {
		t.Fatalf("addBackend address = %q", addr)
	}
	if addedJSON == "" {
		t.Fatal("addBackend did not call native addBackend")
	}
	got, err := r.backendAddress("session-1")
	if err != nil {
		t.Fatalf("backendAddress: %v", err)
	}
	if got != addr {
		t.Fatalf("backendAddress = %q, want %q", got, addr)
	}
	if err := r.removeBackend(context.Background(), "SESSION-1"); err != nil {
		t.Fatalf("removeBackend: %v", err)
	}
	if removedName != "SESSION-1" {
		t.Fatalf("removeBackend name = %q", removedName)
	}
	if _, err := r.backendAddress("session-1"); !errors.Is(err, ErrBackendNotFound) {
		t.Fatalf("backendAddress after remove = %v, want ErrBackendNotFound", err)
	}
}

func TestEmbeddedRunnerRejectsDynamicBackendWhenStopped(t *testing.T) {
	r := &embeddedRunner{backends: map[string]string{}}
	backend, err := normalizeBackend(Backend{Name: "session-1", Address: "127.0.0.1:25566"})
	if err != nil {
		t.Fatalf("normalizeBackend: %v", err)
	}
	if _, err := r.addBackend(context.Background(), backend); !errors.Is(err, ErrNotStarted) {
		t.Fatalf("addBackend stopped = %v, want ErrNotStarted", err)
	}
	if err := r.removeBackend(context.Background(), "session-1"); !errors.Is(err, ErrNotStarted) {
		t.Fatalf("removeBackend stopped = %v, want ErrNotStarted", err)
	}
}

// The isolate thread belongs to the OS thread that created it, so vialite_run
// needs a thread of its own while every other call uses the creating one.
func TestEmbeddedRunNativeSeparatesRunThreadFromCallThread(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	isolate, creator, attached := unsafe.Pointer(new(int64)), unsafe.Pointer(new(int64)), unsafe.Pointer(new(int64))
	stopRun := make(chan struct{})
	var attachedTo, ranOn, addedOn, shutDownOn, detachedFrom unsafe.Pointer
	symbols := &nativeSymbols{
		attachThread: func(isolate unsafe.Pointer, thread *unsafe.Pointer) int {
			attachedTo = isolate
			*thread = attached
			return 0
		},
		detachThread: func(thread unsafe.Pointer) int { detachedFrom = thread; return 0 },
		run:          func(thread unsafe.Pointer) int { ranOn = thread; <-stopRun; return 0 },
		shutdown:     func(thread unsafe.Pointer) int { shutDownOn = thread; close(stopRun); return 0 },
		addBackend: func(thread unsafe.Pointer, _ string) string {
			addedOn = thread
			return "127.0.0.1:41000"
		},
	}
	r, done := startEmbeddedRunNative(ctx, symbols, isolate, creator)

	if _, err := r.addBackend(ctx, Backend{Name: "session-1", Address: "127.0.0.1:25566"}); err != nil {
		t.Fatalf("addBackend: %v", err)
	}
	cancel()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("runNative returned %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("runNative did not return")
	}

	if attachedTo != isolate || ranOn != attached {
		t.Fatal("vialite_run did not run on a thread attached to the isolate")
	}
	if addedOn != creator || shutDownOn != creator {
		t.Fatal("a call into the runtime did not use the creating thread")
	}
	if detachedFrom != attached {
		t.Fatal("runNative returned before the run thread was detached")
	}
}

// A runtime that is slow to stop must not leave backend calls waiting: they hold
// the lock address lookups need.
func TestEmbeddedRunnerRejectsDynamicBackendWhileShuttingDown(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	shuttingDown := make(chan struct{})
	stopRun := make(chan struct{})
	symbols := &nativeSymbols{
		attachThread: func(unsafe.Pointer, *unsafe.Pointer) int { return 0 },
		detachThread: func(unsafe.Pointer) int { return 0 },
		run:          func(unsafe.Pointer) int { <-stopRun; return 0 },
		shutdown:     func(unsafe.Pointer) int { close(shuttingDown); return 0 },
	}
	r, done := startEmbeddedRunNative(ctx, symbols, nil, unsafe.Pointer(new(int64)))
	cancel()
	<-shuttingDown

	added := make(chan error, 1)
	go func() {
		_, err := r.addBackend(context.Background(), Backend{Name: "session-1", Address: "127.0.0.1:25566"})
		added <- err
	}()
	select {
	case err := <-added:
		if !errors.Is(err, ErrNotStarted) {
			t.Fatalf("addBackend while shutting down = %v, want ErrNotStarted", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("addBackend hung while the runtime was shutting down")
	}

	close(stopRun)
	if err := <-done; err != nil {
		t.Fatalf("runNative returned %v", err)
	}
}

// startEmbeddedRunNative wires a runner the way run does and starts runNative.
func startEmbeddedRunNative(ctx context.Context, symbols *nativeSymbols, isolate, thread unsafe.Pointer) (*embeddedRunner, <-chan error) {
	calls := make(chan func(unsafe.Pointer))
	callsStopped := make(chan struct{})
	r := &embeddedRunner{
		backends:     map[string]string{},
		symbols:      symbols,
		thread:       thread,
		calls:        calls,
		callsStopped: callsStopped,
	}
	r.healthy.Store(true)
	done := make(chan error, 1)
	go func() { done <- r.runNative(ctx, symbols, isolate, thread, calls, callsStopped) }()
	return r, done
}
