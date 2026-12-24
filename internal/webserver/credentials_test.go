//go:build linux || darwin

package webserver

import (
	"context"
	"errors"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"testing"
	"time"
)

// Reading the peer's credentials must leave the connection's deadlines
// working; otherwise a keep-alive read never times out and Close hangs.
func TestSocketCredentialsKeepDeadlines(t *testing.T) {
	dir, err := os.MkdirTemp("/tmp", "pwcred-")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(dir) })
	ln, err := net.Listen("unix", filepath.Join(dir, "s.sock"))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = ln.Close() }()

	client, err := net.Dial("unix", ln.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = client.Close() }()
	server, err := ln.Accept()
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = server.Close() }()

	r, _ := http.NewRequestWithContext(context.WithValue(context.Background(), connContextKey, server), http.MethodGet, "/", nil)
	if uid, _ := getSocketCredentials(r, createTestLogger(t)); uid != os.Getuid() {
		t.Fatalf("peer uid %d, want %d", uid, os.Getuid())
	}

	if err := server.SetReadDeadline(time.Now().Add(100 * time.Millisecond)); err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() {
		_, err := server.Read(make([]byte, 1))
		done <- err
	}()
	select {
	case err := <-done:
		if !errors.Is(err, os.ErrDeadlineExceeded) {
			t.Fatalf("read returned %v, want a deadline error", err)
		}
	case <-time.After(5 * time.Second):
		// Unblock the stuck read so the test can finish.
		_ = client.Close()
		t.Fatal("read ignored its deadline after the credentials were read")
	}
}
