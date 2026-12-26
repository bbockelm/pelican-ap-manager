package webserver

import (
	"compress/gzip"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"strings"

	"github.com/PelicanPlatform/classad/classad"
	"github.com/htcondor/golang-htcondor/droppriv"
	"github.com/htcondor/golang-htcondor/logging"
	"github.com/htcondor/golang-htcondor/sandbox"
	"github.com/klauspost/compress/zstd"
)

// Handlers serves the sandbox API.
//
// A sandbox is registered by a local process on the Unix socket, identified by
// its peer credentials. It may register only jobs whose account -- OsUser, else
// Owner, the account the sandbox is read and written as -- is its own; root and
// the account pelican-web runs as may register any job. A TCP connection carries
// no caller identity, so registration is refused there.
type Handlers struct {
	db            *DB
	logger        *logging.Logger
	socketPath    string
	listenAddress string

	// selfUID is the account pelican-web runs as.
	selfUID int
	// lookupUID maps an account name to its uid, the way the sandbox
	// package's account switching does.
	lookupUID func(ctx context.Context, name string) (int, error)
	// peerCredentials returns the uid and gid of the process at the other end
	// of a Unix socket, or -1, -1 for any other connection.
	peerCredentials func(r *http.Request) (int, int)
	// switchesAccount reports whether sandbox files are read and written as
	// the job's account. When not, they are read and written as pelican-web's
	// own account, which can then serve only its own jobs.
	switchesAccount func() bool
}

func NewHandlers(db *DB, logger *logging.Logger, socketPath, listenAddress string) *Handlers {
	return &Handlers{
		db:              db,
		logger:          logger,
		socketPath:      socketPath,
		listenAddress:   listenAddress,
		selfUID:         os.Geteuid(),
		lookupUID:       lookupAccountUID,
		peerCredentials: func(r *http.Request) (int, int) { return getSocketCredentials(r, logger) },
		switchesAccount: managerSwitchesAccount,
	}
}

// managerSwitchesAccount reports whether the sandbox package's droppriv
// manager switches to a job's account. A variable so tests run as root can
// stand in for a pelican-web that switches.
var managerSwitchesAccount = func() bool { return droppriv.DefaultManager().Enabled() }

// lookupAccountUID resolves an account with droppriv's lookup, the one the
// sandbox package uses to switch to it.
func lookupAccountUID(ctx context.Context, name string) (int, error) {
	info, err := droppriv.LookupUser(ctx, name)
	if err != nil {
		return -1, err
	}
	return int(info.UID), nil
}

// sandboxAccount names the account the sandbox package reads and writes a
// job's files as: OsUser when the ad has it as a string, else Owner.
func sandboxAccount(ad *classad.ClassAd) string {
	if v, ok := classad.GetAs[string](ad, "OsUser"); ok {
		return strings.TrimSpace(v)
	}
	v, _ := classad.GetAs[string](ad, "Owner")
	return strings.TrimSpace(v)
}

// authorizeAccount reports whether the process running as uid may have
// pelican-web read and write the job's files, which it does as the job's
// account.
func (h *Handlers) authorizeAccount(ctx context.Context, uid int, ad *classad.ClassAd) error {
	account := sandboxAccount(ad)
	if account == "" {
		return errors.New("the job ad names no OsUser or Owner")
	}
	accountUID, err := h.lookupUID(ctx, account)
	if err != nil {
		return fmt.Errorf("account %q: %w", account, err)
	}
	if !h.switchesAccount() && accountUID != h.selfUID {
		return fmt.Errorf("account %q (uid %d) is not pelican-web's own (uid %d), and pelican-web is not running as root to switch to it", account, accountUID, h.selfUID)
	}
	if uid == 0 || uid == h.selfUID || uid == accountUID {
		return nil
	}
	return fmt.Errorf("uid %d is not account %q (uid %d)", uid, account, accountUID)
}

type RegisterRequest struct {
	ClusterId            int    `json:"ClusterId"`
	ProcId               int    `json:"ProcId"`
	Owner                string `json:"Owner"`
	OsUser               string `json:"OsUser"`
	Iwd                  string `json:"Iwd"`
	Cmd                  string `json:"Cmd"`
	TransferInput        string `json:"TransferInput,omitempty"`
	TransferOutput       string `json:"TransferOutput,omitempty"`
	TransferExecutable   bool   `json:"TransferExecutable,omitempty"`
	In                   string `json:"In,omitempty"`
	Out                  string `json:"Out,omitempty"`
	Err                  string `json:"Err,omitempty"`
	TransferOutputRemaps string `json:"TransferOutputRemaps,omitempty"`
}

type RegisterResponse struct {
	Token      string   `json:"token"`
	ExpiresAt  int64    `json:"expires_at"`
	InputURLs  []string `json:"input_urls"`
	OutputURLs []string `json:"output_urls"`
}

func (h *Handlers) HandleRegister(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
		return
	}

	// The caller is identified by its Unix socket peer credentials. Any other
	// connection has no identity to check the job's account against.
	uid, gid := h.peerCredentials(r)
	if uid < 0 {
		h.logger.Errorf(logging.DestinationGeneral, "Refused sandbox registration from %s: registration is served only on the Unix socket (PELICAN_REGISTRATION_SOCKET), whose peer credentials identify the caller", r.RemoteAddr)
		http.Error(w, "Registration requires a Unix domain socket connection", http.StatusForbidden)
		return
	}

	body, err := io.ReadAll(r.Body)
	if err != nil {
		h.logger.Errorf(logging.DestinationGeneral, "Failed to read request body: %v", err)
		http.Error(w, "Failed to read request body", http.StatusBadRequest)
		return
	}

	var req RegisterRequest
	if err := json.Unmarshal(body, &req); err != nil {
		h.logger.Errorf(logging.DestinationGeneral, "Failed to parse registration request: %v", err)
		http.Error(w, "Invalid JSON", http.StatusBadRequest)
		return
	}

	jobID := fmt.Sprintf("%d.%d", req.ClusterId, req.ProcId)

	// The stored ad always carries OsUser, so the sandbox package reads it
	// rather than falling back to Owner; an empty one would mean pelican-web's
	// own account.
	if strings.TrimSpace(req.OsUser) == "" {
		req.OsUser = req.Owner
	}

	// Convert JSON to ClassAd format for storage using native marshalling
	jobAdString, err := classad.Marshal(&req)
	if err != nil {
		h.logger.Errorf(logging.DestinationGeneral, "Failed to convert request to ClassAd: %v", err)
		http.Error(w, "Failed to convert request", http.StatusBadRequest)
		return
	}

	// Authorize the ad as stored, which is the ad the sandbox is served from.
	storedAd, err := classad.Parse(jobAdString)
	if err != nil {
		h.logger.Errorf(logging.DestinationGeneral, "Failed to parse job ad for job %s: %v", jobID, err)
		http.Error(w, "Failed to convert request", http.StatusBadRequest)
		return
	}
	if err := h.authorizeAccount(r.Context(), uid, storedAd); err != nil {
		h.logger.Errorf(logging.DestinationGeneral, "Refused sandbox registration of job %s from uid %d: %v", jobID, uid, err)
		http.Error(w, "Forbidden: the job's account is not the caller's", http.StatusForbidden)
		return
	}

	token, expiresAt, err := h.db.RegisterJob(jobID, jobAdString, req.Owner, uid, gid)
	if err != nil {
		h.logger.Errorf(logging.DestinationGeneral, "Failed to register job: %v", err)
		http.Error(w, "Failed to register job", http.StatusInternalServerError)
		return
	}

	// Construct URLs based on whether we're on Unix socket or HTTP
	var baseURL string
	if h.socketPath != "" {
		baseURL = fmt.Sprintf("pelican+unix://%s", h.socketPath)
	} else {
		baseURL = fmt.Sprintf("pelican://%s", h.listenAddress)
	}

	inputURL := fmt.Sprintf("%s/sandboxes/%s/input", baseURL, jobID)
	outputURL := fmt.Sprintf("%s/sandboxes/%s/output", baseURL, jobID)

	h.logger.Infof(logging.DestinationGeneral, "Registered job %s with token for UID=%d GID=%d", jobID, uid, gid)

	w.Header().Set("Content-Type", "application/json")
	if err := json.NewEncoder(w).Encode(RegisterResponse{
		Token:      token,
		ExpiresAt:  expiresAt,
		InputURLs:  []string{inputURL},
		OutputURLs: []string{outputURL},
	}); err != nil {
		// The job is registered either way; the client simply did not get its
		// token, and will have to register again.
		h.logger.Errorf(logging.DestinationGeneral, "Failed to write registration response for job %s: %v", jobID, err)
	}
}

func (h *Handlers) HandleGetSandbox(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet && r.Method != http.MethodHead {
		http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
		return
	}

	jobID := extractJobID(r.URL.Path)
	if jobID == "" {
		http.Error(w, "Invalid job ID", http.StatusBadRequest)
		return
	}

	// Authenticate via bearer token or Unix socket credentials
	jobAd, ok := h.authenticateRequest(w, r, jobID)
	if !ok {
		return
	}

	h.logger.Infof(logging.DestinationGeneral, "Serving input sandbox for job %s", jobID)

	// Determine compression format based on Accept-Encoding header
	acceptEncoding := r.Header.Get("Accept-Encoding")
	useZstd := strings.Contains(acceptEncoding, "zstd")

	if useZstd {
		w.Header().Set("Content-Type", "application/x-tar")
		w.Header().Set("Content-Encoding", "zstd")
		w.Header().Set("Content-Disposition", fmt.Sprintf("attachment; filename=\"sandbox-%s-input.tar.zst\"", jobID))

		if r.Method == http.MethodHead {
			return
		}

		zstdw, err := zstd.NewWriter(w)
		if err != nil {
			h.logger.Errorf(logging.DestinationGeneral, "Failed to create zstd writer for job %s: %v", jobID, err)
			http.Error(w, "Failed to create compression writer", http.StatusInternalServerError)
			return
		}
		// Close flushes the final zstd frame, so it cannot be deferred and
		// discarded: a failure there means the client received a truncated
		// tarball, and the response has already been declared a success.
		if err := sandbox.CreateInputSandboxTar(r.Context(), jobAd, zstdw); err != nil {
			_ = zstdw.Close()
			h.logger.Errorf(logging.DestinationGeneral, "Failed to create input sandbox for job %s: %v", jobID, err)
			return
		}
		if err := zstdw.Close(); err != nil {
			h.logger.Errorf(logging.DestinationGeneral, "Failed to flush zstd input sandbox for job %s (client received a truncated tarball): %v", jobID, err)
			return
		}
	} else {
		w.Header().Set("Content-Type", "application/x-tar")
		w.Header().Set("Content-Encoding", "gzip")
		w.Header().Set("Content-Disposition", fmt.Sprintf("attachment; filename=\"sandbox-%s-input.tar.gz\"", jobID))

		if r.Method == http.MethodHead {
			return
		}

		gzw := gzip.NewWriter(w)

		// As above: gzip's Close writes the trailer, so an ignored error here is
		// a silently corrupt tarball.
		if err := sandbox.CreateInputSandboxTar(r.Context(), jobAd, gzw); err != nil {
			_ = gzw.Close()
			h.logger.Errorf(logging.DestinationGeneral, "Failed to create input sandbox for job %s: %v", jobID, err)
			return
		}
		if err := gzw.Close(); err != nil {
			h.logger.Errorf(logging.DestinationGeneral, "Failed to flush gzip input sandbox for job %s (client received a truncated tarball): %v", jobID, err)
			return
		}
	}
}

func (h *Handlers) HandlePutSandbox(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPut {
		http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
		return
	}

	jobID := extractJobID(r.URL.Path)
	if jobID == "" {
		http.Error(w, "Invalid job ID", http.StatusBadRequest)
		return
	}

	// Authenticate via bearer token or Unix socket credentials
	jobAd, ok := h.authenticateRequest(w, r, jobID)
	if !ok {
		return
	}

	// Detect compression type from Content-Encoding header
	contentEncoding := r.Header.Get("Content-Encoding")

	var reader io.Reader
	defer func() { _ = r.Body.Close() }()

	if contentEncoding == "zstd" {
		// Decompress using zstd
		zstdr, err := zstd.NewReader(r.Body)
		if err != nil {
			h.logger.Errorf(logging.DestinationGeneral, "Failed to create zstd reader for job %s: %v", jobID, err)
			http.Error(w, "Failed to decompress zstd data", http.StatusBadRequest)
			return
		}
		defer zstdr.Close() // zstd readers have no error to report
		reader = zstdr
	} else {
		// Default to gzip
		gzr, err := gzip.NewReader(r.Body)
		if err != nil {
			h.logger.Errorf(logging.DestinationGeneral, "Failed to create gzip reader for job %s: %v", jobID, err)
			http.Error(w, "Failed to read gzip data", http.StatusBadRequest)
			return
		}
		defer func() { _ = gzr.Close() }()
		reader = gzr
	}

	if err := sandbox.ExtractOutputSandbox(r.Context(), jobAd, reader); err != nil {
		h.logger.Errorf(logging.DestinationGeneral, "Failed to extract output sandbox for job %s: %v", jobID, err)
		http.Error(w, "Failed to extract output sandbox", http.StatusInternalServerError)
		return
	}

	h.logger.Infof(logging.DestinationGeneral, "Successfully extracted output sandbox for job %s", jobID)

	w.WriteHeader(http.StatusOK)
	if _, err := w.Write([]byte("Upload successful")); err != nil {
		// The sandbox is already extracted; only the acknowledgement was lost.
		h.logger.Errorf(logging.DestinationGeneral, "Failed to acknowledge output sandbox upload for job %s: %v", jobID, err)
	}
}

// authenticateRequest finds the registration a request may use, by bearer
// token or by Unix socket peer credentials, and returns its job ad. The
// registration is checked again here, not only when it was made: the
// registrant must still be allowed the job's account.
func (h *Handlers) authenticateRequest(w http.ResponseWriter, r *http.Request, jobID string) (*classad.ClassAd, bool) {
	var (
		registrantUID int
		jobAdJSON     string
	)
	authHeader := r.Header.Get("Authorization")
	if strings.HasPrefix(authHeader, "Bearer ") {
		token := strings.TrimPrefix(authHeader, "Bearer ")
		validatedJobID, uid, _, adJSON, err := h.db.ValidateToken(token)
		if err != nil {
			h.logger.Errorf(logging.DestinationGeneral, "Invalid token for job %s: %v", jobID, err)
			http.Error(w, "Unauthorized", http.StatusUnauthorized)
			return nil, false
		}

		if validatedJobID != jobID {
			h.logger.Errorf(logging.DestinationGeneral, "Token job ID mismatch: expected %s, got %s", jobID, validatedJobID)
			http.Error(w, "Unauthorized", http.StatusUnauthorized)
			return nil, false
		}
		registrantUID, jobAdJSON = uid, adJSON
	} else {
		uid, gid := h.peerCredentials(r)
		if uid < 0 {
			http.Error(w, "Missing or invalid authorization", http.StatusUnauthorized)
			return nil, false
		}
		adJSON, err := h.db.ValidateUIDAccess(jobID, uid, gid)
		if err != nil {
			h.logger.Errorf(logging.DestinationGeneral, "UID/GID validation failed for job %s: %v", jobID, err)
			http.Error(w, "Unauthorized", http.StatusUnauthorized)
			return nil, false
		}
		registrantUID, jobAdJSON = uid, adJSON
	}

	jobAd, err := classad.Parse(jobAdJSON)
	if err != nil {
		h.logger.Errorf(logging.DestinationGeneral, "Failed to parse job ad for job %s: %v", jobID, err)
		http.Error(w, "Failed to parse job ad", http.StatusInternalServerError)
		return nil, false
	}
	if err := h.authorizeAccount(r.Context(), registrantUID, jobAd); err != nil {
		h.logger.Errorf(logging.DestinationGeneral, "Refused sandbox access to job %s registered by uid %d: %v", jobID, registrantUID, err)
		http.Error(w, "Forbidden", http.StatusForbidden)
		return nil, false
	}
	return jobAd, true
}

func extractJobID(path string) string {
	// Extract job ID from paths like /sandboxes/123.0/input or /sandboxes/123.0/output
	parts := strings.Split(strings.Trim(path, "/"), "/")
	if len(parts) >= 2 && parts[0] == "sandboxes" {
		return parts[1]
	}
	return ""
}
