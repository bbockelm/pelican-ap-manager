package webserver

import (
	"context"
	"crypto/tls"
	"fmt"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"sync"
	"time"

	htcondorconfig "github.com/htcondor/golang-htcondor/config"
	htcondorlogging "github.com/htcondor/golang-htcondor/logging"

	"github.com/bbockelm/pelican-ap-manager/internal/statuspage"
	"github.com/htcondor/golang-htcondor/webapi/httpserver"
)

var connContextKey = &struct{}{}

// ServerConfig holds configuration options for creating a web server.
type ServerConfig struct {
	ListenAddress  string
	SocketPath     string
	TLSCert        string
	TLSKey         string
	DBPath         string
	Logger         *htcondorlogging.Logger
	HTCondorConfig *htcondorconfig.Config
	ScheddAddr     string
	// CollectorHost and ScheddName locate pelican-man's ads for the status
	// page: the collector it advertises to and the ScheddName it publishes.
	CollectorHost string
	ScheddName    string
}

type Server struct {
	db              *DB
	handlers        *Handlers
	htcondorHandler *httpserver.Handler
	httpServer      *http.Server
	logger          *htcondorlogging.Logger
	listenAddr      string
	socketPath      string
	tlsCert         string
	tlsKey          string
	cleanupStop     chan struct{}

	// listener is written by Start and read by GetListenerAddr, which callers
	// use to discover a dynamically assigned port while Start is still running.
	// Those are different goroutines, so the field needs a lock.
	listenerMu sync.RWMutex
	listener   net.Listener
}

// setListener publishes the bound listener.
func (s *Server) setListener(ln net.Listener) {
	s.listenerMu.Lock()
	defer s.listenerMu.Unlock()
	s.listener = ln
}

func NewServer(listenAddr, socketPath, tlsCert, tlsKey, dbPath string, logger *htcondorlogging.Logger) (*Server, error) {
	return NewServerWithConfig(&ServerConfig{
		ListenAddress: listenAddr,
		SocketPath:    socketPath,
		TLSCert:       tlsCert,
		TLSKey:        tlsKey,
		DBPath:        dbPath,
		Logger:        logger,
	})
}

// NewServerWithConfig creates a new server using a config object
func NewServerWithConfig(config *ServerConfig) (*Server, error) {
	listenAddr := config.ListenAddress
	socketPath := config.SocketPath
	tlsCert := config.TLSCert
	tlsKey := config.TLSKey
	dbPath := config.DBPath
	logger := config.Logger
	db, err := NewDB(dbPath)
	if err != nil {
		return nil, fmt.Errorf("failed to initialize database: %w", err)
	}

	handlers := NewHandlers(db, logger, socketPath, listenAddr)

	// Create HTCondor HTTP handler (best effort). If it fails due to missing
	// HTCondor configuration (common in unit tests), we continue without it.
	var htcondorHandler *httpserver.Handler
	htcondorConfig := config.HTCondorConfig
	if htcondorConfig == nil {
		var err error
		htcondorConfig, err = htcondorconfig.New()
		if err != nil {
			logger.Warnf(htcondorlogging.DestinationGeneral, "HTCondor config unavailable: %v", err)
		}
	}

	if htcondorConfig != nil {
		// Try to get schedd address from config
		scheddAddr := config.ScheddAddr
		if scheddAddr == "" {
			if host, _ := htcondorConfig.Get("SCHEDD_HOST"); host != "" {
				port, _ := htcondorConfig.Get("SCHEDD_PORT")
				if port == "" {
					port = "9618" // Default schedd port
				}
				scheddAddr = host + ":" + port
			}
		}

		// Get database paths from config or use defaults
		oauth2DBPath, _ := htcondorConfig.Get("HTTP_API_OAUTH2_DB_PATH")
		idpDBPath, _ := htcondorConfig.Get("HTTP_API_IDP_DB_PATH")

		htcondorHandlerCfg := httpserver.HandlerConfig{
			Logger:         logger,
			HTCondorConfig: htcondorConfig,
			ScheddAddr:     scheddAddr,
			OAuth2DBPath:   oauth2DBPath,
			IDPDBPath:      idpDBPath,
			EnableMCP:      false, // OAuth2 issuer not needed yet
		}

		if handler, err := httpserver.NewHandler(htcondorHandlerCfg); err == nil {
			htcondorHandler = handler
		} else {
			logger.Warnf(htcondorlogging.DestinationGeneral, "HTCondor handler disabled: %v", err)
		}
	}

	mux := newMux(handlers, htcondorHandler, logger)

	// The administrators' status page. Its identity comes from the Unix
	// socket peer or from the API's own authentication.
	var api http.Handler
	if htcondorHandler != nil {
		api = htcondorHandler
	}
	status := newStatusPage(config, htcondorConfig, api, logger)
	mux.Handle(statuspage.Path, status)
	mux.Handle(statuspage.Path+"/", status)

	srv := &Server{
		db:              db,
		handlers:        handlers,
		htcondorHandler: htcondorHandler,
		httpServer:      newHTTPServer(mux, defaultTimeouts),
		logger:          logger,
		listenAddr:      listenAddr,
		socketPath:      socketPath,
		tlsCert:         tlsCert,
		tlsKey:          tlsKey,
		cleanupStop:     make(chan struct{}),
	}

	return srv, nil
}

// newMux routes the sandbox API and, when present, the golang-htcondor API.
func newMux(handlers *Handlers, htcondorHandler *httpserver.Handler, logger *htcondorlogging.Logger) *http.ServeMux {
	mux := http.NewServeMux()

	// Mount pelican-specific handlers
	mux.HandleFunc("/api/v1/sandbox/register", handlers.HandleRegister)
	mux.HandleFunc("/sandboxes/", func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path[len(r.URL.Path)-6:] == "/input" {
			handlers.HandleGetSandbox(w, r)
		} else if r.URL.Path[len(r.URL.Path)-7:] == "/output" {
			handlers.HandlePutSandbox(w, r)
		} else {
			http.Error(w, "Not found", http.StatusNotFound)
		}
	})

	// Mount golang-htcondor handler at /api/ if available. The handler already
	// registers routes under /api/v1, so we avoid StripPrefix to preserve the
	// expected path structure (e.g., /api/v1/ping).
	if htcondorHandler != nil {
		logger.Infof(htcondorlogging.DestinationGeneral, "Mounting golang-htcondor HTTP API at /api/")
		mux.Handle("/api/", htcondorHandler)
	}

	return mux
}

// httpTimeouts are the limits the HTTP server enforces.
type httpTimeouts struct {
	// header bounds the TLS handshake and reading a request's headers.
	header time.Duration
	// progress bounds each read of a request body, each write of up to 64 KiB
	// of a response, and the discard of an unread body; a body must also
	// arrive at 64 KiB per progress spent waiting (see withProgressDeadlines).
	// There is no limit on a whole request: a sandbox tarball takes as long
	// as it takes.
	progress time.Duration
	// idle bounds how long a kept-alive connection waits for its next request.
	idle time.Duration
}

// defaultTimeouts are constants rather than configuration. A peer that makes
// no progress for a minute has stalled; nothing on a working connection, local
// socket or LAN, waits that long for a single read or write.
var defaultTimeouts = httpTimeouts{
	header:   30 * time.Second,
	progress: 60 * time.Second,
	idle:     60 * time.Second,
}

func newHTTPServer(handler http.Handler, to httpTimeouts) *http.Server {
	// HTTP/1 only. The progress deadlines are connection deadlines, which is
	// what they are under HTTP/1; HTTP/2 turns them into per-stream timers
	// that fire even while the handler is quietly working. The TLS config
	// never offered h2, so this only makes that explicit.
	var protocols http.Protocols
	protocols.SetHTTP1(true)
	return &http.Server{
		Handler:           withProgressDeadlines(handler, to.progress),
		ReadHeaderTimeout: to.header,
		IdleTimeout:       to.idle,
		Protocols:         &protocols,
		// ConnContext injects the connection into request context for Unix socket credential extraction
		ConnContext: func(ctx context.Context, c net.Conn) context.Context {
			return context.WithValue(ctx, connContextKey, c)
		},
	}
}

func (s *Server) Start(ctx context.Context) error {
	go s.cleanupLoop(ctx)

	var err error

	// Generate or use existing TLS certificates
	if err := s.ensureCertificates(); err != nil {
		return fmt.Errorf("failed to ensure certificates: %w", err)
	}

	// TLS is required for both domain socket and TCP
	if s.tlsCert == "" || s.tlsKey == "" {
		return fmt.Errorf("TLS certificate and key are required")
	}

	// Load TLS certificate
	cert, err := tls.LoadX509KeyPair(s.tlsCert, s.tlsKey)
	if err != nil {
		return fmt.Errorf("failed to load TLS certificate: %w", err)
	}

	tlsConfig := &tls.Config{
		MinVersion:   tls.VersionTLS12,
		Certificates: []tls.Certificate{cert},
	}
	s.httpServer.TLSConfig = tlsConfig

	// Decide whether to use Unix socket or TCP. The listener is held locally
	// until it is bound, then published once under the lock.
	var ln net.Listener
	if s.socketPath != "" {
		// Remove existing socket file if present
		if _, err := os.Stat(s.socketPath); err == nil {
			if err := os.Remove(s.socketPath); err != nil {
				return fmt.Errorf("failed to remove existing socket: %w", err)
			}
		}

		unixListener, err := net.Listen("unix", s.socketPath)
		if err != nil {
			return fmt.Errorf("failed to listen on Unix socket %s: %w", s.socketPath, err)
		}
		// Best effort: a leftover socket file is removed and re-bound on the next start.
		defer func() { _ = os.Remove(s.socketPath) }()

		// Set socket permissions to allow access
		if err := os.Chmod(s.socketPath, 0666); err != nil {
			s.logger.Errorf(htcondorlogging.DestinationGeneral, "Failed to set socket permissions: %v", err)
		}

		// Wrap Unix socket listener with TLS
		ln = tls.NewListener(unixListener, tlsConfig)
		s.logger.Infof(htcondorlogging.DestinationGeneral, "Starting TLS web server on Unix socket %s", s.socketPath)
	} else if s.listenAddr != "" {
		s.logger.Infof(htcondorlogging.DestinationGeneral, "Starting TLS HTTPS server on %s with cert=%s key=%s", s.listenAddr, s.tlsCert, s.tlsKey)
		s.logger.Warnf(htcondorlogging.DestinationGeneral, "Sandbox registration is refused on %s: a TCP connection carries no caller identity; register on the Unix socket (PELICAN_REGISTRATION_SOCKET)", s.listenAddr)

		tcpListener, err := net.Listen("tcp", s.listenAddr)
		if err != nil {
			return fmt.Errorf("failed to create TCP listener: %w", err)
		}

		// Wrap TCP listener with TLS
		ln = tls.NewListener(tcpListener, tlsConfig)
	} else {
		return fmt.Errorf("either listenAddr or socketPath must be specified")
	}
	s.setListener(ln)

	// Initialize golang-htcondor handler routes and background tasks if present.
	if s.htcondorHandler != nil {
		if err := s.htcondorHandler.Start(ctx, ln, "https"); err != nil {
			return fmt.Errorf("failed to start htcondor handler: %w", err)
		}
	}

	errChan := make(chan error, 1)
	go func() {
		if err := s.httpServer.Serve(ln); err != nil && err != http.ErrServerClosed {
			errChan <- fmt.Errorf("server error: %w", err)
		}
		close(errChan)
	}()

	select {
	case <-ctx.Done():
		s.logger.Infof(htcondorlogging.DestinationGeneral, "Web server shutting down")
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()

		close(s.cleanupStop)

		if err := s.httpServer.Shutdown(shutdownCtx); err != nil {
			s.logger.Errorf(htcondorlogging.DestinationGeneral, "Error during shutdown: %v", err)
		}

		if err := s.db.Close(); err != nil {
			s.logger.Errorf(htcondorlogging.DestinationGeneral, "Error closing database: %v", err)
		}

		return ctx.Err()
	case err := <-errChan:
		close(s.cleanupStop)
		_ = s.db.Close()
		return err
	}
}

// ensureCertificates generates TLS certificates if they don't already exist
// Creates the certificate directory if needed
func (s *Server) ensureCertificates() error {
	// If certificates already exist, nothing to do
	if _, err := os.Stat(s.tlsCert); err == nil {
		if _, err := os.Stat(s.tlsKey); err == nil {
			s.logger.Infof(htcondorlogging.DestinationGeneral, "Using existing TLS certificates: %s", s.tlsCert)
			return nil
		}
	}

	// Create certificate directory if it doesn't exist
	certDir := filepath.Dir(s.tlsCert)
	if err := os.MkdirAll(certDir, 0755); err != nil {
		return fmt.Errorf("failed to create certificate directory %s: %w", certDir, err)
	}
	// Create key directory if different
	keyDir := filepath.Dir(s.tlsKey)
	if keyDir != certDir {
		if err := os.MkdirAll(keyDir, 0755); err != nil {
			return fmt.Errorf("failed to create key directory %s: %w", keyDir, err)
		}
	}

	// Generate new certificate chain
	s.logger.Infof(htcondorlogging.DestinationGeneral, "Generating new TLS certificate chain in %s", certDir)

	// Determine hostname for certificate
	hostname := "localhost"
	if s.listenAddr != "" {
		// Extract hostname from address (e.g., "localhost:8080" -> "localhost")
		if h, _, err := net.SplitHostPort(s.listenAddr); err == nil {
			hostname = h
		}
	}

	if err := GenerateTestCertificate(s.tlsCert, s.tlsKey, hostname); err != nil {
		return fmt.Errorf("failed to generate TLS certificates: %w", err)
	}

	s.logger.Infof(htcondorlogging.DestinationGeneral, "Successfully generated TLS certificate chain")
	return nil
}

func (s *Server) cleanupLoop(ctx context.Context) {
	ticker := time.NewTicker(1 * time.Hour)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-s.cleanupStop:
			return
		case <-ticker.C:
			if err := s.db.CleanupExpiredTokens(); err != nil {
				s.logger.Errorf(htcondorlogging.DestinationGeneral, "Failed to cleanup expired tokens: %v", err)
			} else {
				s.logger.Debugf(htcondorlogging.DestinationGeneral, "Cleaned up expired tokens")
			}

			if err := s.db.CleanupExpiredJobs(); err != nil {
				s.logger.Errorf(htcondorlogging.DestinationGeneral, "Failed to cleanup expired jobs: %v", err)
			} else {
				s.logger.Debugf(htcondorlogging.DestinationGeneral, "Cleaned up expired jobs")
			}
		}
	}
}

// GetListenerAddr returns the actual listener address (useful when using :0 for dynamic port assignment)
func (s *Server) GetListenerAddr() string {
	s.listenerMu.RLock()
	defer s.listenerMu.RUnlock()
	if s.listener != nil {
		return s.listener.Addr().String()
	}
	return ""
}
