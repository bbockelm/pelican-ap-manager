# Pelican Manager Web Server

The `pelican-web` daemon manages job sandboxes over HTTP, on a Unix domain socket or TCP/TLS. It uses the golang-htcondor sandbox API for creating and extracting job sandboxes.

`pelican-web` is a separate daemon from `pelican-man`, which serves no HTTP at all. Keeping them apart is what lets `pelican-man` avoid linking the web stack (OAuth2/OIDC, OpenTelemetry, sqlite) — roughly half its binary size. Add it to `DAEMON_LIST` alongside `PELICAN_MANAGER`:

```
PELICAN_WEB    = /usr/sbin/pelican-web
DAEMON_LIST    = $(DAEMON_LIST) PELICAN_MANAGER PELICAN_WEB
DC_DAEMON_LIST = +PELICAN_MANAGER PELICAN_WEB
```

`DC_DAEMON_LIST` marks the daemon as a DaemonCore daemon, putting it under `condor_master`'s liveness supervision: the master expects a `DC_CHILDALIVE` heartbeat and kills a daemon that stops sending one (`NOT_RESPONDING_TIMEOUT`). The built-in list covers only HTCondor's own daemons, so a third-party one has to be added.

Without `PELICAN_WEB` running, Pelican transfer plugins cannot register sandboxes.

## Features

- **Sandbox Creation**: Automatically creates input tarballs from job ClassAds using `github.com/htcondor/golang-htcondor/sandbox`
- **Sandbox Extraction**: Extracts output tarballs to appropriate filesystem locations
- **Privilege Dropping**: When running as root, automatically drops privileges using droppriv manager for secure file operations
- **Dual Authentication**: Supports both Unix socket UID/GID authentication and bearer token authentication
- **Registration by the job's account**: A sandbox is registered only on the Unix socket, by the job's own account, root, or the account `pelican-web` runs as
- **Database Persistence**: SQLite database stores job registrations and authentication tokens

## Configuration

The web server is configured via HTCondor configuration macros:

```
# Option 1: Unix domain socket (recommended for local access with UID/GID authentication)
PELICAN_REGISTRATION_SOCKET = $(SPOOL)/pelican_manager.sock

# Option 2: TCP/HTTP listen address (bearer tokens only; registration is refused)
PELICAN_MANAGER_WEB_LISTEN_ADDRESS = :8080

# Optional: TLS certificate and key paths (for TCP mode)
PELICAN_MANAGER_WEB_TLS_CERT = /path/to/cert.pem
PELICAN_MANAGER_WEB_TLS_KEY = /path/to/key.pem

# Optional: Database path (defaults to SPOOL/pelican-web.db)
PELICAN_MANAGER_WEB_DB_PATH = /path/to/pelican-web.db

# Optional: Privilege dropping configuration (automatic when running as root)
DROP_PRIVILEGES = TRUE
CONDOR_USER = condor
# CONDOR_IDS = 123:456  # Override UID:GID
```

If neither `PELICAN_MANAGER_WEB_LISTEN_ADDRESS` nor `PELICAN_REGISTRATION_SOCKET` is set, the web server will not start.

## Privilege Dropping

When pelican-man is started as root:
- Automatically enables `droppriv` manager from golang-htcondor
- Drops effective privileges to the condor user (configurable via `CONDOR_USER`)
- File operations (reading/writing sandboxes) are performed as the job owner
- Web server itself runs with condor privileges for socket/port access

## REST API

### POST /api/v1/sandbox/register

Register a new job and receive authentication credentials and sandbox URLs.

Registration is served only on the Unix socket. The caller is identified by its peer credentials, and the job's account — `OsUser`, or `Owner` when `OsUser` is empty — must be the caller's own. Root and the account `pelican-web` runs as may register a job for any account. When `pelican-web` does not run as root it cannot switch accounts, so it registers only jobs of its own account. A TCP connection carries no caller identity, so registration over TCP is refused with 403.

**Request Body** (Job ClassAd in JSON format):
```json
{
  "ClusterId": 12345,
  "ProcId": 0,
  "Owner": "user@domain",
  "Iwd": "/path/to/working/directory",
  "Cmd": "/bin/executable",
  "TransferExecutable": true,
  "TransferInput": "input1.txt,input2.dat",
  "In": "stdin.txt"
}
```

**Response:**
```json
{
  "token": "pelican_token_AbCdEfGh1234567890...",
  "expires_at": 1735689599,
  "input_urls": ["pelican+unix:///var/lib/condor/spool/pelican_manager.sock/sandboxes/12345.0/input"],
  "output_urls": ["pelican+unix:///var/lib/condor/spool/pelican_manager.sock/sandboxes/12345.0/output"]
}
```

The token is used as a bearer token for subsequent requests. If using Unix sockets, UID/GID authentication is also supported.

**Errors:**
- Status: 403 Forbidden (not a Unix socket connection, or the job's account is not the caller's)
- Status: 400 Bad Request (invalid JSON)

### GET /sandboxes/{JOBID}/input

Download the input sandbox for a job as a gzipped tarball. The tarball is created from the job's ClassAd using `sandbox.CreateInputSandboxTar()`.

**Headers:**
- `Authorization: Bearer pelican_token_AbCdEfGh1234567890...` (required for TCP mode)

**Authentication:**
- Unix socket: Authenticated via UID/GID of connecting process
- TCP: Requires valid bearer token

**Tarball Contents:**
- Executable (if `TransferExecutable` is true)
- Files listed in `TransferInput`
- Standard input file (if `In` is set and not a URL)
- All files are read with proper privilege dropping

**Response:**
- Content-Type: `application/x-tar`
- Status: 200 OK with gzipped tarball
- Status: 401 Unauthorized (invalid or expired token, or UID mismatch)
- Status: 403 Forbidden (the registration's account is no longer allowed to its registrant)
- Status: 500 Internal Server Error (if sandbox creation fails)

### PUT /sandboxes/{JOBID}/output

Upload the output sandbox for a job as a gzipped tarball. The tarball is extracted using `sandbox.ExtractOutputSandbox()`.

**Headers:**
- `Authorization: Bearer pelican_token_AbCdEfGh1234567890...` (required for TCP mode)
- `Content-Type: application/x-tar`

**Request Body:** Gzipped tarball data

**Authentication:**
- Unix socket: Authenticated via UID/GID of connecting process
- TCP: Requires valid bearer token

**Extraction Behavior:**
- Files are extracted to `Iwd` (initial working directory)
- `TransferOutput` list filters which files are extracted (if specified)
- `_condor_stdout` is remapped to `Out` path
- `_condor_stderr` is remapped to `Err` path
- Files are written with proper privilege dropping

**Response:**
- Status: 200 OK (success)
- Status: 401 Unauthorized (invalid or expired token, or UID mismatch)
- Status: 403 Forbidden (the registration's account is no longer allowed to its registrant)
- Status: 400 Bad Request (invalid gzip data)
- Status: 500 Internal Server Error (extraction failed)

## Security

### Token-Based Authentication (TCP mode)
- Tokens are randomly generated with the `pelican_token_` prefix
- Tokens are salted and hashed using SHA-256 before storage
- Tokens expire after 24 hours
- Expired tokens older than 7 days are automatically cleaned up
- Bearer token authentication is required for all sandbox operations over TCP
- Tokens are issued only on the Unix socket; TCP serves sandboxes for tokens issued there

### UID/GID Authentication (Unix socket mode)
- On Linux: Uses SO_PEERCRED to retrieve peer process credentials
- On macOS: Uses LOCAL_PEERCRED
- Job registrations store the registering process's UID/GID
- The job's account (`OsUser`, else `Owner`) must resolve to the registering UID, unless that UID is root or the account `pelican-web` runs as
- Every sandbox download and upload checks the stored registration again by the same rule
- Sandbox access by UID validates that the requesting UID matches the registering UID
- No bearer token required when UID/GID authentication succeeds

### Privilege Management
- droppriv manager handles all filesystem operations
- Files are read/written as the job owner, not the daemon user
- Thread-local privilege transitions ensure isolation
- Root privileges are never used for actual file I/O

## Status page

`GET /status` is a read-only page showing what `pelican-man` advertises to the collector for this schedd:

- **Health**: `pelican-man` version, last advertise time, and the mode of rate limiting, sandbox validation and the shadow hook (from the `PelicanManager` ad).
- **Rate limits**: static and dynamic limits with their expression, rate, installed state, expiry, counters and warnings (from `PelicanLimit` ads).
- **Sandbox validation**: job and input counts, recent holds, and sandboxes with a validation state (from the `PelicanSandboxValidation` and `PelicanSandbox` ads).
- **Shadow hook**: answers by status, inputs, checksum outcomes and latency (from the `PelicanShadowHook` ad).

The attributes are listed in [pelican-summary-ad-attributes.md](pelican-summary-ad-attributes.md) and [pelican-limit-ad-attributes.md](pelican-limit-ad-attributes.md). `pelican-web` queries `COLLECTOR_HOST` (or `PELICAN_MANAGER_COLLECTOR_HOST`) for only the attributes the page shows, at most once every 10 seconds; page loads in that time share the result.

Access:

- On the Unix socket the caller is the peer's account: `curl --unix-socket $(condor_config_val PELICAN_REGISTRATION_SOCKET) -k https://localhost/status` (the socket serves TLS).
- Over TCP the caller is whoever the `/api/` mount authenticates (bearer token or browser session).
- The caller must be a queue super user as the schedd sees it:
  - `QUEUE_SUPER_USERS` is read the way the schedd reads it: `SCHEDD.QUEUE_SUPER_USERS` if set, else the plain value. A `PELICAN_WEB.QUEUE_SUPER_USERS` value is ignored.
  - A name without a domain is in `UID_DOMAIN`, so `alice` and `alice@$(UID_DOMAIN)` match each other in either direction. Domains compare without case, and one that is a dotted prefix of the other matches it.
  - A `%group` entry matches a caller in `UID_DOMAIN` whose account the group lists as a member. A member's primary group does not count, as in the schedd.
  - The account the schedd runs as is a super user unless `PERSONAL_CONDOR_IS_SUPER_USER` is false. That account is `CONDOR_IDS`, else `condor`.
  - `condor@child`, `condor@parent` and `condor@family` are the daemons' own session identities and never match.
  - A Unix socket peer is matched by uid, so an account in SSSD or LDAP matches its name in the list. A `%group` entry needs the peer's account name, which a release build (no cgo) reads only from `/etc/passwd`. A peer whose account is only in SSSD or LDAP is therefore not matched by `%group`. List it by name instead.
- An unauthenticated caller gets 401; an authenticated caller not in the list gets 403.
- The page's script and stylesheet under `/status/static/` hold no data and are served to anyone.

## Database

The web server uses SQLite to store:
- Job registrations (job_id, job_ad_json, owner, owner_uid, owner_gid)
- Authentication tokens (hashed_token, salt, expires_at)

The database schema includes indexes for efficient token validation, UID lookups, and cleanup.

The full job ClassAd JSON is stored to enable sandbox operations without additional lookups.

## URL Schemes

- `pelican+unix:///path/to/socket/sandboxes/JOB.ID/input` - Unix socket access
- `pelican://host:port/sandboxes/JOB.ID/input` - HTTP/HTTPS access
- `pelican://localhost:8080/sandboxes/JOB.ID/output` - Example output URL

## Implementation Details

### Sandbox Creation (Input)
Uses `github.com/htcondor/golang-htcondor/sandbox.CreateInputSandboxTar()`:
- Reads `TransferInput`, `Cmd`, `In` from job ClassAd
- Respects `TransferExecutable` flag
- Skips URLs in file lists
- Drops privileges to job owner for file reads
- Streams tarball directly to HTTP response

### Sandbox Extraction (Output)
Uses `github.com/htcondor/golang-htcondor/sandbox.ExtractOutputSandbox()`:
- Extracts to `Iwd` directory
- Filters by `TransferOutput` if specified
- Remaps `_condor_stdout`/`_condor_stderr` to `Out`/`Err`
- Drops privileges to job owner for file writes
- Handles subdirectories and permissions

## Future Enhancements

- Support for golang-htcondor/httpserver Handler interface
- Streaming support for very large sandboxes
- Compression level configuration
- Rate limiting for API endpoints
