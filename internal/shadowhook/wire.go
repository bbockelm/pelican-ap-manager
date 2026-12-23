// Package shadowhook is shared by pelican-man's local hook API and the
// pelican-shadow-hook binary: the request and response exchanged over the
// Unix socket, the job-ad attribute syntaxes the Pelican plugin reads, the
// execution-point information extracted from the job ad, and the advisory
// policy that decides whether a job start is failed.
package shadowhook

// PreparePath is the API endpoint the hook posts a Request to.
const PreparePath = "/v1/prepare"

// Request asks pelican-man to prepare one job's start.
type Request struct {
	Cluster int64 `json:"cluster"`
	Proc    int64 `json:"proc"`
	// EP is what the shadow's job ad says about the execution point. Only the
	// job's identity is taken from the job queue; this is trusted only for
	// choosing caches for this job.
	EP EPInfo `json:"ep"`
	// DeadlineUnixMilli is when the hook stops waiting for the answer
	// (Unix milliseconds); pelican-man answers before it. Zero means none.
	DeadlineUnixMilli int64 `json:"deadline_ms,omitempty"`
}

// EPInfo is the execution-point information in the shadow's job ad.
type EPInfo struct {
	// MachineAttrs holds the job ad's MachineAttr<Name>0 string attributes,
	// keyed by the full attribute name.
	MachineAttrs map[string]string `json:"machine_attrs,omitempty"`
	// StartdIPAddr is the job ad's StartdIpAddr (a sinful string).
	StartdIPAddr string `json:"startd_ip_addr,omitempty"`
	// RemoteHost is the job ad's RemoteHost ("slot1@host").
	RemoteHost string `json:"remote_host,omitempty"`
}

// Status values of a Response.
const (
	// StatusOK: everything that was attempted finished within the budget.
	StatusOK = "ok"
	// StatusPartial: the time budget expired; the response holds what was
	// known then.
	StatusPartial = "partial"
	// StatusFailed: the advisory policy found a provable checksum mismatch.
	StatusFailed = "failed"
	// StatusDenied: the caller may not ask about this job.
	StatusDenied = "denied"
	// StatusUnknownJob: the job is not in the queue.
	StatusUnknownJob = "unknown-job"
	// StatusUnavailable: the hook could not reach pelican-man (hook-side only).
	StatusUnavailable = "unavailable"
	// StatusError: anything else.
	StatusError = "error"
)

// Prestage summaries.
const (
	PrestageDone    = "done"
	PrestagePartial = "partial"
	PrestageSkipped = "skipped"
)

// Response is pelican-man's answer.
type Response struct {
	Status  string `json:"status"`
	Message string `json:"message,omitempty"`
	// Sandbox is the input-validation readiness: ready, not-ready or unknown.
	Sandbox string `json:"sandbox,omitempty"`
	// LocationSource names where the EP location came from: the machine
	// attribute, "startd-address", or "none".
	LocationSource string `json:"location_source,omitempty"`
	// Caches are the preferred caches in order, as https://host[:port].
	Caches []string `json:"caches,omitempty"`
	// DirectorFallback is set when the plugin may fall back to the director
	// after Caches (the list is emitted with a trailing "+").
	DirectorFallback bool `json:"director_fallback,omitempty"`
	// CachesChosen counts the caches chosen through the director (EP-local
	// caches excluded).
	CachesChosen int `json:"caches_chosen,omitempty"`
	// Pins are TLS key pins for caches in Caches.
	Pins []CachePins `json:"pins,omitempty"`
	// Checksums are fresh origin checksums of single-object inputs.
	Checksums []ObjectChecksums `json:"checksums,omitempty"`
	// Prestage is done, partial or skipped.
	Prestage          string `json:"prestage,omitempty"`
	PrestageStarted   int    `json:"prestage_started,omitempty"`
	PrestageCompleted int    `json:"prestage_completed,omitempty"`
	// CacheMismatches counts (object, cache) pairs whose cache reported a
	// checksum that differs from the origin's.
	CacheMismatches int `json:"cache_mismatches,omitempty"`
}

// CachePins are the pins for one cache.
type CachePins struct {
	// HostPort is the cache's host:port.
	HostPort string `json:"host_port"`
	// Pins are "sha256/<base64>" values.
	Pins []string `json:"pins"`
}

// ObjectChecksums are the checksums of one input object.
type ObjectChecksums struct {
	// URL is the input as written in TransferInput.
	URL string `json:"url"`
	// Values are checksums in the plugin's encoding (see ParseDigest).
	Values []Checksum `json:"values"`
}

// Checksum is one algorithm's value.
type Checksum struct {
	Alg   string `json:"alg"`
	Value string `json:"value"`
}

// DefaultSocketName is the socket's file name under $(LOCK) when
// PELICAN_MANAGER_HOOK_SOCKET is not set.
const DefaultSocketName = "pelican_man_hook.sock"
