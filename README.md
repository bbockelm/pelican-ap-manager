# pelican-ap-manager

Two HTCondor daemons that watch Pelican data movement on an access point and keep it from overwhelming itself.

- **`pelican-man`** reads the schedd's transfer and job history, aggregates it per user / endpoint / site / direction, advertises the result to the collector, and installs **schedd startup limits** so jobs do not start faster than the data can be staged.
- **`pelican-web`** serves the HTTP surface: the sandbox API the Pelican transfer plugin calls, plus the golang-htcondor REST API at `/api/`.

They are separate binaries so `pelican-man` does not link the web stack (OAuth2/OIDC, OpenTelemetry, sqlite) — roughly half its size. Run one or both.

---

## Install

### RPM

Each release carries an RPM for x86_64 and aarch64 on the [releases page](https://github.com/bbockelm/pelican-ap-manager/releases). It requires the `condor` package:

```bash
dnf install ./pelican-ap-manager-<version>-1.x86_64.rpm
```

It installs `pelican-man` and `pelican-web` in `/usr/sbin` and the configuration in `/etc/condor/config.d/99-pelican-manager.conf`. That file starts nothing: uncomment its `DAEMON_LIST` and `DC_DAEMON_LIST` lines, then run `condor_reconfig; condor_restart -daemon MASTER`.

`config.d` is read before `LOCAL_CONFIG_FILE`, so a `DAEMON_LIST` set there replaces the one in the drop-in. Check with `condor_config_val -v DAEMON_LIST`. If it comes from another file, put the `DAEMON_LIST`, `DC_DAEMON_LIST`, `PELICAN_MANAGER` and `PELICAN_WEB` lines in that file instead. Keep them together: if `DAEMON_LIST` names `PELICAN_MANAGER` and no file defines `PELICAN_MANAGER`, `condor_master` exits. The same happens if a configuration-management tool deletes the drop-in, as some do with files in `config.d` that they do not manage.

### Tarball

Download the archive for your platform from the [releases page](https://github.com/bbockelm/pelican-ap-manager/releases) and unpack it over `/usr`:

```bash
tar -xzf pelican-ap-manager_<version>_linux_amd64.tar.gz --strip-components=1 -C /usr
```

That puts `pelican-man` and `pelican-web` in `/usr/sbin` — where `condor_master` expects to find daemons — the [shadow hook](#shadow-hook) in `/usr/libexec/pelican-ap-manager/`, and the docs plus a ready-made drop-in configuration under `/usr/share/doc/pelican-ap-manager/`.

Verify, and check the checksums against `SHA256SUMS.txt` from the same release:

```bash
pelican-man -version
pelican-web -version
```

The archive does not install anything into `/etc/condor/config.d`. Copy the example there, then uncomment its `DAEMON_LIST` and `DC_DAEMON_LIST` lines when you are ready to start the daemons:

```bash
cp /usr/share/doc/pelican-ap-manager/99-pelican-manager.conf /etc/condor/config.d/
```

## Upgrading from v0.1.0

**The binaries were renamed** — `pelican-man` and `pelican-web` became
`pelican-man` and `pelican-web`, to match Pelican's hyphenated style. v0.1.0
shipped the underscored names.

Extracting a newer tarball over an existing install does **not** remove the old
files, so the old paths keep working and keep pointing at the *old* binary. If
your configuration still says `PELICAN_MANAGER = /usr/local/sbin/pelican-man`,
`condor_master` will go on starting the v0.1.0 daemon and nothing will look
wrong. Update both paths and delete the old files:

```conf
PELICAN_MANAGER = /usr/local/sbin/pelican-man
PELICAN_WEB     = /usr/local/sbin/pelican-web
```

```bash
sudo rm -f /usr/local/sbin/pelican-man /usr/local/sbin/pelican-web
sudo condor_restart -master
# Confirm which binary is actually running:
pelican-man -version
```

Nothing else changed: the HTCondor subsystem names (`PELICAN_MANAGER`,
`PELICAN_WEB`), every configuration macro, the log file names, and the htcondordb
table names are all unaffected.

---

## Quick start: observe everything, enforce only what you wrote

This is the configuration most sites should start from. The control loop runs, classifies every (user, site) pair, and publishes what it *would* do — but the only limits actually installed are the ones you wrote by hand.

```
# /etc/condor/config.d/99-pelican-manager.conf

PELICAN_MANAGER = /usr/sbin/pelican-man
PELICAN_WEB     = /usr/sbin/pelican-web

# Start them...
DAEMON_LIST = $(DAEMON_LIST) PELICAN_MANAGER PELICAN_WEB

# ...and mark them as DaemonCore daemons. This puts them under the master's
# liveness supervision: it expects a DC_CHILDALIVE heartbeat and kills a daemon
# that stops sending one (see NOT_RESPONDING_TIMEOUT). Both daemons send it.
# The built-in list covers only HTCondor's own daemons, so a third-party one has
# to be added; the leading + appends rather than replacing.
DC_DAEMON_LIST = +PELICAN_MANAGER PELICAN_WEB

# Watch, but do not act on the controller's own conclusions.
PELICAN_MANAGER_ENFORCEMENT_MODE = observing

# ... except these, which are yours and always apply.
PELICAN_MANAGER_RATE_RULES          = ligo_ucsd, psu_all
PELICAN_MANAGER_RATE_RULE_LIGO_UCSD = user=ligo site=UCSD rate=20 window=60s
PELICAN_MANAGER_RATE_RULE_PSU_ALL   = site=PSU-LIGO rate=5 window=2m note="incident 4471"

# The job-ad attribute naming the execution site (the schedd's copy of the
# machine's GLIDEIN_ResourceName). site= limits test the machine attribute.
PELICAN_MANAGER_SITE_ATTRIBUTE = MachineAttrGLIDEIN_ResourceName0
```

Then:

```bash
condor_reconfig            # picks up the new daemons
condor_restart -daemon MASTER   # if PELICAN_MANAGER/PELICAN_WEB are new to DAEMON_LIST
```

Confirm it took:

```bash
# The daemons are alive and answer DaemonCore commands.
condor_ping -type PELICAN_MANAGER DC_NOP
condor_ping -type PELICAN_WEB     DC_NOP

# What the daemon has decided, and whether each rule is being enforced.
pelican-man -rules

# What is actually installed in the schedd right now.
pelican-man -limits
```

```
$ pelican-man -limits
Startup limits in schedd submit-1@ap.example.org:

NAME                       RATE     ALLOWED  SKIPPED  LAST SKIP  LAST IGNORED  EXPIRES      EXPRESSION
pelican_static_ligo_ucsd   20/1m0s  431      12       1m02s ago  3m14s ago     in 5h12m3s   (MY.Owner =?= "ligo" && TARGET.GLIDEIN_ResourceName =?= "…
pelican_static_psu_all     5/2m0s   88       0        never      never         in 5h12m3s   (TARGET.GLIDEIN_ResourceName =?= "PSU-LIGO")

SKIPPED counts the times this limit held a job back. LAST SKIP is when pelican-man last saw
that count grow; it checks once a cycle, and shows - for a limit it does not track.
LAST IGNORED is when the schedd last discarded a negotiator match because of the limit.

Expressions, as the schedd evaluates them (MY is the job, TARGET the matched machine):
  pelican_static_ligo_ucsd
    (MY.Owner =?= "ligo" && TARGET.GLIDEIN_ResourceName =?= "UCSD")
  pelican_static_psu_all
    (TARGET.GLIDEIN_ResourceName =?= "PSU-LIGO")
```

An `ALLOWED` count that stays at 0 while matching jobs run means the expression matches nothing.

You should see one limit per static rule. If you see limits named `pelican_dynamic_*`, you are in `enforcing` mode, not `observing`.

HTCondor itself has no command for this — startup limits live inside the schedd and no `condor_q` or `condor_status` option lists them — which is why `pelican-man` provides it.

When you are ready to let the controller act:

```
PELICAN_MANAGER_ENFORCEMENT_MODE = enforcing
```

---

## Rate rules

A **rule** caps how fast jobs matching a selector may start. Rules have an **origin**, and the origin decides whether the enforcement mode applies to them:

| Origin | Comes from | `observing` | `enforcing` |
|---|---|:---:|:---:|
| `static` | you, in configuration or the rule store | installed | installed |
| `dynamic` | the control loop, from observed transfer performance | withheld | installed |

That asymmetry is the feature: you can evaluate the controller against a real workload for weeks without giving it the throttle, while a handful of hand-written limits stay in force the whole time.

### Declaring a static rule

Name your rules in a list macro, then give each one a body. The body macro is the rule name upper-cased:

```
PELICAN_MANAGER_RATE_RULES            = ligo_ucsd, gpu_burst
PELICAN_MANAGER_RATE_RULE_LIGO_UCSD   = user=ligo site=UCSD rate=20 window=60s
PELICAN_MANAGER_RATE_RULE_GPU_BURST   = expr=(JOB.RequestGpus > 0) rate=2 window=30s note="staging is the bottleneck"
```

One macro per rule rather than one macro holding all of them, so a rule can be dropped in (or pulled out) from its own `config.d` file.

### Rule body syntax

| Key | Meaning |
|---|---|
| `user=<owner>` | Job owner. `*` or omitted matches any. |
| `site=<site>` | Execution site: the matched machine's attribute derived from `PELICAN_MANAGER_SITE_ATTRIBUTE` (see [Site attribute](#site-attribute)). `*` or omitted matches any. |
| `sources=<a,b>` | Only jobs with a `transfer_input_files` URL under one of these prefixes (see below). |
| `rate=<n>` | Jobs allowed per window. **`rate=0` counts matching starts without blocking any** — useful for sizing a limit before committing to a number. |
| `window=<dur>` | Rate window; default `60s`, which matches the negotiation cadence. |
| `expires=<dur>` | Retire the rule this long from now. Default: never. |
| `disabled=<bool>` | Keep the rule on file without installing it. |
| `expr=<classad>` | Raw ClassAd expression, replacing `user`/`site`/`sources` entirely. |
| `note="..."` | Free-form commentary, carried into the store, the logs and the ads. |

Values with spaces must be quoted: `note="incident 4471"`.

A `sources=` prefix matches at a path-component boundary: `osdf:///ospool/ligo` matches `osdf:///ospool/ligo/run1/x.dat`, not `osdf:///ospool/ligo2/x.dat`. The OSDF spellings `osdf:///ns`, `osdf://ns`, `stash:///ns`, `pelican://osg-htc.org[:443]/ns` and a bare `/ns` are equivalent, as prefix and as job input. Other URLs match on scheme, host and path. Scheme and host are case-insensitive; the path is not. As HTCondor does, a credential-scoped input (`name+osdf://`, `name.osdf://`, `name-osdf://`) counts as its final scheme. `?` and `#` end a path component, and repeated slashes and `/./` are ignored. A prefix may not contain whitespace, `,`, `"`, `\`, `^`, `[` or `]`.

`sources=` reads `TransferInput`; URLs that `PROTECTED_URL_TRANSFER_MAPFILE` moves into `TransferInputFilesFrom_*` are not seen.

**A malformed rule stops the daemon.** That is deliberate: an admin who believes a limit is in force when a typo silently dropped it is worse off than one whose daemon refuses to start. Check the log if `pelican-man` will not come up.

### Site attribute

`PELICAN_MANAGER_SITE_ATTRIBUTE` names the job-ad attribute that records the execution site, which is what job and transfer history carry. The schedd copies machine attribute `X` into the job as `MachineAttrX0` when `X` is listed in `SYSTEM_JOB_MACHINE_ATTRS`.

A `site=` limit is evaluated against the matched machine ad, so it tests `X` itself: `MachineAttrGLIDEIN_ResourceName0` becomes `TARGET.GLIDEIN_ResourceName`, as do `MATCH_EXP_JOB_GLIDEIN_ResourceName` and `MATCH_GLIDEIN_ResourceName`. Any other name is used unchanged for both. The site value is compared case-insensitively; a machine without the attribute does not match.

The daemon logs the machine attribute at startup. Every 10 minutes, and whenever the rule set changes, it asks the collector whether some machine ad carries each static rule's site; a rule with none gets a `StaticLimitWarning`.

### Examples

```
# One user at one site.
user=ligo site=UCSD rate=20 window=60s

# Every user at a site that is having a bad day; expires on its own.
site=PSU-LIGO rate=5 window=2m expires=48h note="ticket 4471"

# One user everywhere.
user=cms rate=100 window=60s

# Only jobs reading inputs from one OSDF namespace.
user=ligo sources=osdf:///ospool/ligo rate=10

# Count without throttling, to size a future limit.
site=UNL rate=0 note="measuring before we pick a number"

# Anything the selectors cannot express.
expr=(JOB.RequestMemory > 32768 && TARGET.HasSingularity) rate=4

# Match everything, deliberately. A rule with no selector at all is rejected;
# you have to say "*" so it cannot happen by accident.
user=* rate=500 window=60s
```

### Limits are leases, not settings

A rule you declare is permanent; the schedd limit derived from it is not. Every limit `pelican-man` installs requests a lease equal to the schedd's `STARTUP_LIMIT_MAX_EXPIRATION` (5 minutes by default), read from the local HTCondor configuration (`SCHEDD.STARTUP_LIMIT_MAX_EXPIRATION` first; expressions such as `6*3600` are evaluated). It is renewed at two thirds of the lease the schedd actually grants, which `pelican-man` reads back after each write. If the schedd grants less than requested, a warning is logged once and shown by `pelican-man -limits` and `-rules`. A limit is rewritten only for a renewal or a change to its rule; reconciling an unchanged rule does not touch the schedd.

That is deliberate. These limits exist only because `pelican-man` decided they should, and it is the only thing that can decide they should not. On a clean shutdown it releases its limits; if it dies, they lapse within one lease rather than staying until somebody notices an unexplained limit in the schedd.

This pairs with `DC_DAEMON_LIST`. A daemon that *hangs* rather than crashes stops sending `DC_CHILDALIVE`, so `condor_master` kills it — and a killed daemon stops renewing, so its limits lapse on schedule.

Schedds that refill a limit's token bucket on renewal over-admit by up to `rate` jobs per renewal. The shipped configuration makes that rare:

```
SCHEDD.STARTUP_LIMIT_MAX_EXPIRATION = 21600   # 6h lease, renewed every 4h
```

A crashed `pelican-man` then leaves its limits in force for up to that long.

A limit whose rule is removed, or a dynamic rule withheld by observing mode, is released in the next cycle. A dynamic rule whose pair leaves RED is kept until its limit has held back no job for 10 minutes, then deleted from the store. After a restart, `pelican-man` keeps only unexpired limits that match a current rule; it releases any other limit carrying its tag.

`PELICAN_MANAGER_LIMIT_LEASE` shortens the lease; a value above `STARTUP_LIMIT_MAX_EXPIRATION` is capped to it, with a warning.

### When the schedd refuses a limit

`CREATE_STARTUP_LIMIT` needs `ADMINISTRATOR` authorization on the schedd, and an older schedd lacks the command. A limit the schedd refuses is logged at error level once per distinct reason, published as `StaticLimitActive = false` with the reason in `StaticLimitError`, and shown as `FAILED` by `pelican-man -rules`.

### Where rules live

Rules are persisted so they survive a restart and can be inspected while running. By default that is a JSON document under `SPOOL`:

```
PELICAN_MANAGER_RULE_STORE_PATH = $(SPOOL)/pelican_rate_rules.json
```

Point it at an [htcondordb](https://github.com/htcondor/htcondordb) instead to keep rules in the pool database, where `htcondordb-cli` and friends can read and edit them:

```
PELICAN_MANAGER_RULE_DB_ADDRESS = htcondordb.example.org:9618
PELICAN_MANAGER_RULE_DB_TABLE   = pelican_rate_rules
```

The store also holds the control loop's own conclusions (as `dynamic` rules), so you can see what it decided even in `observing` mode, and a restart re-adopts them instead of starting cold.

Configuration-declared rules are reconciled on every startup and `condor_reconfig`: declared rules are written, and rules that disappear from the configuration are retired. Rules written directly into the store by other means are left alone.

### Reading history from htcondordb instead of the schedd

Every poll cycle, `pelican-man` reads recent history twice: the completed-job history, and the transfer records. By default it asks the schedd, and neither read is free — the schedd walks its history files backwards, in its own process, while it is also trying to run jobs. On a busy access point this is the most expensive thing the manager does.

If the pool already runs [htcondordb](https://github.com/htcondor/htcondordb) with `scheddsync` mirroring this schedd, point the manager at the mirror and both reads move off the access point entirely:

```
PELICAN_MANAGER_EPOCH_DB_ADDRESS = auto
```

`auto` finds the local htcondordb the way its own clients do — `HTCONDORDB_ADDRESS_FILE` or `HTCONDORDB_HOST` from the environment, else the address file the daemon publishes. **Use it whenever htcondordb runs on this access point**, because a literal address cannot be written down there: under `condor_master` the command address carries a shared-port socket name derived from the daemon's pid, so it changes every time htcondordb restarts. An address file path works too, if it is somewhere non-default:

```
PELICAN_MANAGER_EPOCH_DB_ADDRESS = /var/log/condor/.htcondordb_address
```

A host and port is for a *remote* htcondordb, which is the only case where the address is stable:

```
PELICAN_MANAGER_EPOCH_DB_ADDRESS = htcondordb.example.org:9618
```

Whichever form, it is re-resolved on every connection attempt, so an htcondordb that restarts is picked up rather than leaving a stale address behind.

The address defaults to `PELICAN_MANAGER_RULE_DB_ADDRESS`, so a site already keeping its rules in htcondordb gets this by setting nothing. Set it to a different address to split the two; leave both unset to read everything from the schedd.

This needs `scheddsync` tailing **both** files — `HISTORY` and `JOB_EPOCH_HISTORY` — because the two reads come from two different places:

| Read | Schedd file | Archive table | Override |
|---|---|---|---|
| Completed jobs | `HISTORY` | `history` | `PELICAN_MANAGER_EPOCH_DB_JOB_TABLE` |
| Transfers | `JOB_EPOCH_HISTORY` | `epoch_history` | `PELICAN_MANAGER_EPOCH_DB_TRANSFER_TABLE` |

There is no separate transfer-history file. `condor_history -transfer-history` reads `JOB_EPOCH_HISTORY` and filters on `EpochAdType` — `INPUT`, `OUTPUT`, `CHECKPOINT` — so the mirrored read applies the same filter. The other record types in that file (`SPAWN`, `EPOCH`) are job-lifecycle records, not transfers, and are excluded.

**It can be told, instead of asking.** `PELICAN_MANAGER_EPOCH_DB_WATCH = true` tails the two archive tables so a poll takes what they gained rather than querying for it. The tail is only ever an accelerator: its rows are used when it can account for the whole interval since the last read, and any gap — the first read, a reconnect, a reset, a buffer overflow — sends that read back to the query, which is cursor-based and covers whatever the gap swallowed. A tail that misbehaves therefore costs a query, never a record. Off by default.

**It degrades, it does not fail.** If the database is unreachable or returns an error, that cycle falls back to the schedd for whichever read failed, and logs it. The consequence of an outage is the load you were trying to avoid, not a blind control loop.

**And it checks before it reads.** htcondordb advertises how far behind each of its tailers is; the daemon reads a source from the database only while that source is caught up — within `PELICAN_MANAGER_DB_MAX_LAG` (10s) and `PELICAN_MANAGER_DB_MAX_LAG_BYTES` (10 KB), and with no reported durability gap. The two leeways exist because a tailer following a busy `job_queue.log` is a few kilobytes behind most of the time, and waiting for exactly EOF would mean almost never reading.

The live queue moves too. `scheddsync` is already tailing `job_queue.log` into the database, so while that table is current the manager reads it from there and does **not** parse the log itself — one process on the access point reads that file rather than two, and the one that does it is the one built for it, with a durable cursor and gap detection. When the mirror falls behind, the local read comes back.

Each source is judged on its own, so a gap in the epoch history does not cost you the completed-job reads. A change of source is logged once, with the reason — not once per poll:

```
reading epoch_history from the schedd: mirror's epoch history is not caught up to the schedd (not_caught_up)
reading epoch_history from htcondordb
```

This needs a collector, since that is where the sync health is published. Without one the database is read unconditionally, which is what the daemon did before it could ask.

A mirror is behind the schedd by however long the sync lags. That is fine here — the manager reacts to rolling windows measured in hours — but a mirror that has fallen far behind will make it react to stale data without saying so. If you run one, monitor the sync.

### Where the daemon's own state lives

Separate from the rules, `pelican-man` keeps working state: how far it has read into transfer and job history, the per-bucket transfer summaries, and the capacity the control loop has settled on for each (user, site) pair. Losing it is not fatal but it is not free either — the daemon comes back having forgotten every pair it had classified, and re-reads a whole lookback window of history to rebuild the summaries.

By default it is a JSON document under `SPOOL`:

```
PELICAN_MANAGER_STATE_PATH = $(SPOOL)/pelican_state.json
```

It can go in htcondordb instead, which is what lets a replacement access point pick up where the last one left off:

```
PELICAN_MANAGER_STATE_DB_ADDRESS = htcondordb.example.org:9618
```

As with the history mirror, this defaults to `PELICAN_MANAGER_RULE_DB_ADDRESS`, so one setting covers both.

The state is not stored as one document. It is written on every poll cycle and most of it does not change between cycles, so it is split across rows — one for the read cursors, one per (user, site) pair, one per summary bucket, and one each for the rolling working sets — and only the rows whose contents actually moved are written. That keeps a steady-state save proportional to what changed rather than to how much history the daemon is holding, and it makes the interesting part queryable:

```sql
SELECT PairKey, CapacityGBPerMin FROM pelican_manager_state WHERE Kind == "pair"
```

The rolling working sets stay as JSON payloads. They are the daemon's own scratch, nothing queries them, and giving them attributes would only add a way to drop a field silently.

**A state load failure is fatal.** If the store is configured and cannot be read, `pelican-man` exits rather than starting with an empty state — coming up blank would silently reset the cursors and discard every classification, and it would look exactly like a healthy first start.

---

## Input validation

`pelican-man` checks the `osdf://`, `stash://` and `pelican://` inputs of idle jobs (`TransferInput`, and `ContainerImage` when it is such a URL) and holds jobs whose inputs cannot be transferred.

```
PELICAN_MANAGER_SANDBOX_VALIDATION = observing   # off | observing | enforcing
```

- `observing` (default) checks and reports; it holds nothing. Each job that would be held is logged once per verdict: `would hold job <id> (owner <owner>, not-found|denied): <reason>`.
- `enforcing` holds those jobs.
- `off` makes no requests.

To roll out holds a few users at a time, list them:

```
PELICAN_MANAGER_SANDBOX_VALIDATION = enforcing
PELICAN_MANAGER_SANDBOX_VALIDATION_ENFORCE_USERS = alice, bob
```

Only jobs whose `Owner` is listed are held. Every other job is still checked, counted and logged as in observing mode (`not holding job <id> (owner <owner>, ...; owner not in the enforced users): <reason>`). Unset or empty means every owner. The daemon logs the scope at startup and on reconfig (`holds=none`, `holds=all-owners` or `holds=only-owners:alice,bob`).

The `PelicanSandboxValidation` ad counts would-hold jobs by reason, by owner (the ten owners with the most), and since start once per job and verdict, alongside the holds made by reason and the jobs left alone because their owner is not listed. See [the attribute reference](docs/pelican-summary-ad-attributes.md#pelicansandboxvalidation-classad-attributes).

For each distinct object URL the daemon asks the federation's director for its origins (`GET <director>/api/v1.0/director/origin/<path>?directread&skipstat`, no credential, redirect not followed; the origins are the redirect target and the `Link` header). It then reads one byte (`Range: bytes=0-0`) from each origin in turn until one returns data. Caches are never consulted. For a namespace that requires a token, the read presents a credential of the job's whose scopes cover the object, or else the one the Pelican plugin would present. Checks are shared by every job with the same (URL, credential); results are reused for `PELICAN_MANAGER_SANDBOX_CHECK_TTL`.

Only federations whose discovery host is in `PELICAN_MANAGER_SANDBOX_FEDERATIONS` are contacted, and only over https. Inputs from other federations, from namespaces with no origin accepting direct reads (the director answers 405), or redirected to a non-https origin are reported as `unknown` and never held.

A job is held when:

- **the object does not exist** — every origin the director listed answered 404, the read presented no credential or one whose scopes cover the object, and the director's list is complete (a `Link` header with fewer than 6 origins, all https).
- **its credential cannot read the object** — every origin answered 401 or 403, the job has exactly one credential, the URL names none, and that credential's issuer or scopes do not cover the object.

Either needs two such observations at least `PELICAN_MANAGER_SANDBOX_CONFIRM_DELAY` apart, the first made after the job was submitted (`QDate`). Any other result in between starts over.

Nothing else holds a job:

- The director's own "no origin has the object" answer.
- A refusal of a credential whose scopes cover the object.
- A credential's claims without a refused read.
- An expired credential, a missing or unreadable one, or a job with several credentials or a named one.
- Timeouts, 5xx responses, other director errors (including 401/403), unreachable, DNS or TLS failures. These are retried a minute later.

Holds are by explicit job id with `JobStatus == 1` and the checked `Owner`, `TransferInput` and `ContainerImage` values in the constraint, at most `PELICAN_MANAGER_SANDBOX_HOLD_LIMIT` per cycle. A job whose inputs were edited in the meantime is not held. The hold reason starts with `pelican-man:` and names the URL, the failure and the two observation times. Reasons and advertised errors contain only fixed text, the job's URL and times; server responses go to the debug log. The schedd records `HoldReasonCode = 1` (`JobHeldByUser`) for holds made over `ACT_ON_JOBS`. A job released after such a hold (its `LastHoldReason` starts with `pelican-man:`) is not checked again.

To select these holds, match the code and the prefix. For example, to release them once a fix is in place:

```
condor_release -constraint 'HoldReasonCode == 1 && regexp("^pelican-man:", HoldReason)'
```

or, as a periodic policy:

```
SYSTEM_PERIODIC_RELEASE = HoldReasonCode == 1 && regexp("^pelican-man:", HoldReason) && (time() - EnteredCurrentStatus) > 3600
```

### Credentials

Credentials are read from HTCondor's OAuth credential directory, `$(SEC_CREDENTIAL_DIRECTORY_OAUTH)/<Owner>/<service>.use`, for the services in the job's `OAuthServicesNeeded` (`*` in a service name is stored as `_`). Any of the job's credentials whose scopes cover the object is used for reads. The files are read as root: this works when `condor_master` starts `pelican-man` as root and it drops privileges as usual. Running unprivileged, protected namespaces are reported as `unknown` and never held. Token contents are not logged or advertised.

## Shadow hook

`pelican-shadow-hook` is a `condor_shadow` prepare-job hook. Before each job starts, it asks `pelican-man` for the job's Pelican inputs and adds three attributes to the job ad that the shadow sends to the starter. The Pelican transfer plugin reads them.

| Attribute | Syntax |
|---|---|
| `PelicanPreferredCaches` | `"https://cache1:8443, https://cache2, +"`: caches for the EP, best first. The trailing `+` lets the plugin use other caches after these. |
| `PelicanCachePins` | `"cache1:8443=sha256/<b64>,sha256/<b64>; cache2:443=sha256/<b64>"`: SPKI SHA-256 pins (leaf and issuer), standard base64, per cache `host:port`. |
| `PelicanExpectedChecksums` | `"<url>=<alg>:<value>[,<alg>:<value>]; <url>=..."`: `<url>` as written in `TransferInput`. `crc32c` and `crc32` are 8 hex digits; `md5` and `sha` (SHA-1) are standard base64. |

It also adds `PelicanHookStatus` (`ok`, `partial`, `failed`, `denied`, `unknown-job`, `unavailable` or `error`), `PelicanHookMessage`, `PelicanHookSandbox` (`ready`, `not-ready` or `unknown`), `PelicanHookLocationSource`, `PelicanHookCachesChosen`, `PelicanHookPrestage`, `PelicanHookCacheMismatches`, `PelicanHookChecksumsDropped` and `PelicanHookPinsDropped`. These attributes are in the starter's copy of the job ad (`.job.ad`), not the schedd's.

The release archive installs it as `/usr/libexec/pelican-ap-manager/pelican-shadow-hook`. From source:

```bash
make hook
install -D -m 0755 bin/pelican-shadow-hook /usr/libexec/pelican-ap-manager/pelican-shadow-hook
```

The job's owner must be able to run it, and only root may write it or its directory.

On the access point:

```
SHADOW_JOB_HOOK_KEYWORD = PELICAN
PELICAN_HOOK_SHADOW_PREPARE_JOB = /usr/libexec/pelican-ap-manager/pelican-shadow-hook
PELICAN_HOOK_SHADOW_PREPARE_JOB_ARGS = -socket $(LOCK)/pelican_man_hook.sock
PELICAN_HOOK_SHADOW_PREPARE_JOB_TIMEOUT = 90
SYSTEM_JOB_MACHINE_ATTRS = $(SYSTEM_JOB_MACHINE_ATTRS) PelicanClientLocation PelicanLocalCaches PelicanLocalCachePins
```

`SHADOW_JOB_HOOK_KEYWORD` applies the hook to every job, whatever its `HookKeyword`. To use it as a default instead, set `SHADOW_DEFAULT_JOB_HOOK_KEYWORD = PELICAN`.

`PELICAN_HOOK_SHADOW_PREPARE_JOB_TIMEOUT` must exceed the hook's `-timeout`. By default the hook reads that macro (for the keyword in `SHADOW_JOB_HOOK_KEYWORD`, else `SHADOW_DEFAULT_JOB_HOOK_KEYWORD`, else `PELICAN`; HTCondor's default is 120) and gives up 5 seconds before it. If it cannot read the configuration, it gives up after 25 seconds. With the values above, the hook waits 85 seconds and `pelican-man` answers within its 60-second budget. It sends its deadline, so `pelican-man` answers before it whatever the budget. A hook that times out puts the job back to idle.

On the execution points (all optional):

```
PelicanClientLocation = "lat=43.07,long=-89.40"
PelicanLocalCaches = "https://cache.site.example:8443"
PelicanLocalCachePins = "cache.site.example:8443=sha256/<b64>"
STARTD_ATTRS = $(STARTD_ATTRS) PelicanClientLocation PelicanLocalCaches PelicanLocalCachePins
```

`PelicanClientLocation` is `lat=<deg>,long=<deg>` or `ip=<address>`. `PelicanLocalCaches` uses the `PelicanPreferredCaches` syntax, without `+`. `PelicanLocalCachePins` uses the `PelicanCachePins` syntax.

For each job, `pelican-man`:

1. Checks that the caller's uid owns the job (`SO_PEERCRED`; root and the daemon's own uid may ask about any job), then reads the job itself from the queue. At most 8 requests per uid and 64 in all are worked on at once; others wait for a slot until their deadline.
2. Reports the input-validation verdict in `PelicanHookSandbox`: the job's last verdict while idle, kept for 15 minutes after it leaves idle. It never fails the job on it.
3. Picks a location hint: the first `PELICAN_MANAGER_HOOK_LOCATION_ATTRS` attribute that is set, else the startd's address if it is globally routable, else none. With a hint, it asks the director's `/api/v1.0/director/object<path>` with `X-Pelican-Client-Location` for each input's namespace and takes the top `PELICAN_MANAGER_HOOK_CACHES` caches from the redirect and `Link` header. The answer is reused per (namespace, hint) for 5 minutes; the namespace is the one the director gives for the object, so a nested namespace gets its own answer. The director confirms it used the hint with an `X-Pelican-Client-Location-Applied` response header. Directors that have not sent the header are also asked for `X-Pelican-Debug` output, and the `locationHint` in it counts as confirmation. Without a confirmation, or without a hint, it picks no director caches. The EP's `PelicanLocalCaches` go first either way.
4. Records each chosen cache's leaf and issuer key pins from a TLS handshake verified against the system roots, reused per host for an hour. EP-local caches the director did not list are not contacted; their pins come from `PelicanLocalCachePins` only.
5. For each single-object input, sends `HEAD` with `Want-Digest: crc32c, md5` to every origin the director lists, with the job's token if the namespace requires one. It records a checksum only when the origin list is complete and all origins agree. An origin with no `Digest` header gives no checksum. Results are reused for `PELICAN_MANAGER_HOOK_CHECKSUM_TTL` (30s) and never past it. An object rewritten at the origin within that time of the last `HEAD` is announced with its old checksum, and the plugin then fails the download of the new object. `osdf:///x`, `osdf://x` and `pelican://<OSDF discovery host>/x` are one object, with one checksum entry. Directories, recursive inputs, `pack=` URLs, URLs with `;`, `,` or whitespace, and federations outside `PELICAN_MANAGER_SANDBOX_FEDERATIONS` are skipped.
6. Asks each chosen cache that the director listed for an input's namespace to prestage that input (`/pelican/api/v1.0/prestage`), with the input's token if its namespace requires one. A cache is never sent a request or token for an input it was not listed for. This is advisory and continues in the background for up to 10 minutes, at most 4 per job and `PELICAN_MANAGER_HOOK_MAX_PRESTAGES` at once. After a prestage, it compares the cache's `Digest` with the origin's.

Every request is https, goes to an allowed federation, and draws from one limiter (`PELICAN_MANAGER_HOOK_REQUEST_RATE`). The answer comes within `PELICAN_MANAGER_HOOK_TIME_BUDGET`; whatever is not ready by then is left out (`PelicanHookStatus = "partial"`). Each added attribute is capped at 8 KiB and all three together at 24 KiB. Whole entries are dropped and counted, never cut.

**The hook is advisory.** If `pelican-man` is unreachable or answers with an error, the hook prints only diagnostics and exits 0, and the job runs. It sets `HookStatusCode = 1` only when it can prove the job would get the wrong data: no `+` in the cache list, every chosen cache reported a checksum, and each differs from the origin's. The shadow then holds the job with `HoldReasonCode = 48` (`HookShadowPrepareJobFailure`) and `HoldReasonSubCode = 1`. Because the hook always ends the cache list with `+`, this does not happen today. A differing cache checksum is counted in `PelicanHookCacheMismatches` instead.

---

## Configuration reference

All settings come from HTCondor configuration macros, resolved the same way `condor_config_val` resolves them. `PELICAN_MANAGER.<KEY>` and `-local-name` scoping both work.

### Rate limiting

| Macro | Default | Meaning |
|---|---|---|
| `PELICAN_MANAGER_ENFORCEMENT_MODE` | `enforcing` | `enforcing` installs static and dynamic rules; `observing` installs only static. |
| `PELICAN_MANAGER_RATE_RULES` | — | List of static rule names, separated by commas or spaces. |
| `PELICAN_MANAGER_RATE_RULE_<NAME>` | — | The body of one rule (see syntax above). |
| `PELICAN_MANAGER_RULE_STORE_PATH` | `$(SPOOL)/pelican_rate_rules.json` | JSON rule store. |
| `PELICAN_MANAGER_RULE_DB_ADDRESS` | — | htcondordb address (`auto`, an address-file path, or `host:port`); overrides the JSON store. |
| `PELICAN_MANAGER_RULE_DB_TABLE` | `pelican_rate_rules` | Table name in htcondordb. |
| `PELICAN_MANAGER_LIMIT_LEASE` | `STARTUP_LIMIT_MAX_EXPIRATION` | How long an installed limit survives without renewal; renewed at two thirds of it. Capped by the schedd's `STARTUP_LIMIT_MAX_EXPIRATION`. |

### Input validation

| Macro | Default | Meaning |
|---|---|---|
| `PELICAN_MANAGER_SANDBOX_VALIDATION` | `observing` | `off`, `observing` (report only) or `enforcing` (hold). |
| `PELICAN_MANAGER_SANDBOX_VALIDATION_ENFORCE_USERS` | — (every owner) | Job `Owner` names, comma or space separated. In enforcing mode only their jobs are held; other jobs are checked and reported as in observing mode. |
| `PELICAN_MANAGER_SANDBOX_REQUEST_RATE` | `1` | Director lookups plus origin reads per second, across all jobs. Bursts up to ten seconds' worth, and at least 6. `0` sends none. |
| `PELICAN_MANAGER_SANDBOX_PROBE` | `true` | Make the 1-byte origin reads. With `false`, nothing is held. |
| `PELICAN_MANAGER_SANDBOX_CHECK_TTL` | `10m` | How long a result per (URL, credential) is reused. |
| `PELICAN_MANAGER_SANDBOX_CONFIRM_DELAY` | `5m` | Least time between the two observations a hold needs. |
| `PELICAN_MANAGER_SANDBOX_HOLD_LIMIT` | `100` | Most jobs held per cycle. `0` means no limit. |
| `PELICAN_MANAGER_OSDF_DISCOVERY_URL` | `https://osg-htc.org` | Federation root for `osdf://` and `stash://` URLs. `pelican://host/...` URLs use `https://host`. Must be https. |
| `PELICAN_MANAGER_SANDBOX_FEDERATIONS` | host of `PELICAN_MANAGER_OSDF_DISCOVERY_URL` | Discovery hosts (`host`, `host:port` or URL; comma or space separated) that may be contacted. |
| `SEC_CREDENTIAL_DIRECTORY_OAUTH` | — | HTCondor's OAuth credential directory; unset means protected namespaces are not checked. |

### Polling and aggregation

| Macro | Default | Meaning |
|---|---|---|
| `PELICAN_MANAGER_POLL_INTERVAL` | `30s` | How often to read new transfer epoch history. |
| `PELICAN_MANAGER_ADVERTISE_INTERVAL` | `1m` | How often to advertise summary ClassAds. |
| `PELICAN_MANAGER_EPOCH_LOOKBACK` | `24h` | How far back to read history at startup. |
| `PELICAN_MANAGER_STATS_WINDOW` | `1h` | Rolling window for in-memory statistics. |
| `PELICAN_MANAGER_DIRECTOR_CACHE_TTL` | `15m` | Cache duration for Pelican director lookups. |

### HTCondor integration

| Macro | Default | Meaning |
|---|---|---|
| `PELICAN_MANAGER_COLLECTOR_HOST` | `COLLECTOR_HOST`, else `localhost:9618` | Collector to advertise to and to locate the schedd through. |
| `PELICAN_MANAGER_SCHEDD_NAME` | `SCHEDD_NAME` | Which schedd to manage. The bare name is fine — the schedd advertises it as `<name>@<fullhostname>` and both forms match. Empty means "the only schedd in the pool". |
| `PELICAN_MANAGER_SITE_ATTRIBUTE` | `MachineAttrGLIDEIN_ResourceName0` | Job-ad attribute naming the execution site, read from job and transfer history. `site=` limits test the machine attribute derived from it; see [Site attribute](#site-attribute). |
| `PELICAN_MANAGER_EPOCH_DB_ADDRESS` | `PELICAN_MANAGER_RULE_DB_ADDRESS` | Read history from an htcondordb mirror instead of the schedd. `auto` for a local htcondordb, an address-file path, or `host:port` for a remote one. Falls back to the schedd on any error. |
| `PELICAN_MANAGER_EPOCH_DB_JOB_TABLE` | `history` | Archive table `scheddsync` mirrors the schedd's `HISTORY` file to. |
| `PELICAN_MANAGER_EPOCH_DB_TRANSFER_TABLE` | `epoch_history` | Archive table `scheddsync` mirrors `JOB_EPOCH_HISTORY` to; the transfer records are here. |
| `PELICAN_MANAGER_EPOCH_DB_QUEUE_TABLE` | `jobs` | Table `scheddsync` mirrors `job_queue.log` to; the live queue is read from here when it is current. |
| `PELICAN_MANAGER_DB_MAX_LAG` | `10s` | How far behind htcondordb's tailer may be while the daemon still reads from it. |
| `PELICAN_MANAGER_DB_MAX_LAG_BYTES` | `10240` | Unconsumed tail, in bytes, that still counts as caught up. |
| `PELICAN_MANAGER_STATE_DB_ADDRESS` | `PELICAN_MANAGER_RULE_DB_ADDRESS` | Keep the daemon's working state in htcondordb rather than the `SPOOL` JSON file. A load failure is fatal. |
| `PELICAN_MANAGER_STATE_DB_TABLE` | `pelican_manager_state` | Table holding the state rows. |
| `PELICAN_MANAGER_ADDRESS_FILE` | `$(LOG)/.pelican_manager_address` | Where the command address is published. |

### Shadow hook

| Macro | Default | Meaning |
|---|---|---|
| `PELICAN_MANAGER_HOOK_SOCKET` | `$(LOCK)/pelican_man_hook.sock` | Unix socket for the hook API. Empty disables it. Read at startup only. |
| `PELICAN_MANAGER_HOOK_REQUEST_RATE` | `1` | Outbound requests per second (director, origins, caches), across all jobs. Bursts up to ten seconds' worth. `0` sends none. |
| `PELICAN_MANAGER_HOOK_TIME_BUDGET` | `60s` | Longest time one hook request takes. |
| `PELICAN_MANAGER_HOOK_CACHES` | `2` | Director caches per job, after the EP's own. |
| `PELICAN_MANAGER_HOOK_CHECKSUM_TTL` | `30s` | How long an origin checksum is used. An object rewritten within this time is announced with its old checksum. |
| `PELICAN_MANAGER_HOOK_LOCATION_ATTRS` | `MachineAttrPelicanClientLocation0` | Job attributes holding the EP's location, first match wins. |
| `PELICAN_MANAGER_HOOK_MAX_PRESTAGES` | `16` | Most prestage requests in flight. |

The hook API shares `PELICAN_MANAGER_OSDF_DISCOVERY_URL`, `PELICAN_MANAGER_SANDBOX_FEDERATIONS` and `SEC_CREDENTIAL_DIRECTORY_OAUTH` with input validation.

### State and logging

| Macro | Default | Meaning |
|---|---|---|
| `PELICAN_MANAGER_STATE_PATH` | `$(SPOOL)/pelican_state.json` | Persisted aggregates and control state. |
| `PELICAN_MANAGER_INFO_PATH` | `$(SPOOL)/pelican_info.json` | The current ClassAds, for local inspection. |
| `PELICAN_MANAGER_LOG` | `$(LOG)/PelicanManagerLog` | Log file. |
| `PELICAN_MANAGER_DEBUG` | — | Log verbosity, e.g. `D_FULLDEBUG` or `cedar:debug`. |

`pelican-web` has its own subsystem scope — `PELICAN_WEB_LOG`, `PELICAN_WEB_DEBUG`, `PELICAN_WEB_ADDRESS_FILE` — so you can turn up its logging without touching the manager. Its other settings keep the `PELICAN_MANAGER_WEB_*` names they have always had; see [docs/WEBSERVER.md](docs/WEBSERVER.md).

---

## Running under `condor_master`

For one complete setup end to end — install, config, and the check to run after
each step — see [docs/deployment-example.md](docs/deployment-example.md).

Both daemons are DaemonCore-style HTCondor daemons. Started as root by `condor_master`, they **drop to the condor user** before opening any file they own, so nothing they write is root-owned. `DROP_PRIVILEGES = false` opts out; `CONDOR_IDS` / `CONDOR_USER` select the target identity.

They also participate in the usual lifecycle:

```bash
condor_reconfig -daemon PELICAN_MANAGER   # reload configuration, including rate rules
condor_off      -daemon PELICAN_MANAGER   # graceful shutdown
condor_ping     -type   PELICAN_MANAGER DC_NOP
```

`condor_reconfig` is enough to add, change or retire a static rule — no restart needed.

Running standalone (no `condor_master`) works too, for a quick look:

```bash
pelican-man -oneshot     # one poll/summarize cycle, then exit
```

---

## Monitoring

```bash
# Aggregated transfer statistics.
condor_status -any -constraint 'MyType == "PelicanSummary"'

# Per-(user,site) limit state, including what the controller would do in
# observing mode.
condor_status -any -constraint 'MyType == "PelicanLimit"'

# What is actually installed in the schedd right now, from any source.
pelican-man -limits-all

# Input validation: counts, would-hold vs held, requests made.
condor_status -any -constraint 'MyType == "PelicanSandboxValidation"'

# Shadow hook: requests, answers, caches chosen, checksums, prestages, latency.
condor_status -any -constraint 'MyType == "PelicanShadowHook"'

# The daemon: version, last advertise, each feature's mode.
condor_status -any -constraint 'MyType == "PelicanManager"'
```

Attribute references: [summary, sandbox, validation, shadow-hook and manager ads](docs/pelican-summary-ad-attributes.md), [limit ads](docs/pelican-limit-ad-attributes.md).

`pelican-web` serves the same ads as a page for administrators at `/status`; see [docs/WEBSERVER.md](docs/WEBSERVER.md#status-page).

`$(SPOOL)/pelican_info.json` carries the same ClassAd content for local inspection, and `$(SPOOL)/pelican_rate_rules.json` shows the rule set as stored.

---

## Troubleshooting

**No limits appear in `pelican-man -limits`.**
Check `PelicanManagerLog` for `limit manager init error`. The manager locates the schedd through `PELICAN_MANAGER_COLLECTOR_HOST`; if the collector is unreachable or the schedd name matches nothing, rate limiting is disabled and the daemon otherwise runs normally. `PELICAN_MANAGER_SCHEDD_NAME` may be set to a name no schedd advertises.

**A `site=` rule never matches.**
`pelican-man -rules` prints the machine attribute `site=` tests and warns when no machine ad in the collector defines it or carries the rule's site; the same warning is `StaticLimitWarning` on the rule's `PelicanLimit` ad and an error in `PelicanManagerLog`. Dynamic limits test the same attribute; when no machine ad defines it, the pair ads carry `SiteAttributeWarning`. Check a real machine ad: `condor_status -af GLIDEIN_ResourceName | sort | uniq -c`.

**`pelican-man` will not start.**
A malformed rate rule is fatal by design. The log names the offending macro and what it could not parse.

**A daemon is killed and restarted for no apparent reason.**
`condor_master` kills a DaemonCore daemon that stops sending `DC_CHILDALIVE`, after `NOT_RESPONDING_TIMEOUT` (an hour by default; `PELICAN_MANAGER_NOT_RESPONDING_TIMEOUT` overrides it per daemon). That is the supervision `DC_DAEMON_LIST` buys, and it is working as intended — something wedged the daemon. Look for what blocked it just before the kill.

**`condor_ping -type PELICAN_MANAGER` cannot reach the daemon.**
Check `DC_DAEMON_LIST` includes it, and read the daemon's own account of how it got its command socket — it logs one of *"accepting shared-port forwarded connections"* (inherited from the master), *"self-registered shared-port endpoint"* (its own entry in `DAEMON_SOCKET_DIR`, which is still reachable), or a plain bind. The address file (`$(LOG)/.pelican_manager_address`) holds whichever address it settled on.

**Transfer plugins cannot register sandboxes.**
`pelican-web` must be in `DAEMON_LIST` and `DC_DAEMON_LIST`; `pelican-man` serves no HTTP. Check `PelicanWebLog` and that `PELICAN_REGISTRATION_SOCKET` is on a short path — a Unix socket path is capped at ~104 bytes.

**Limits appear and disappear.**
The lease is not being renewed. Renewal runs on its own timer at two thirds of the lease, independent of the poll and advertise intervals, so on a healthy daemon this should not happen — look for `refused the update of limit` in the log, or for `condor_master` killing and restarting the daemon. A limit that lapses is reinstalled on the next cycle, so the symptom is intermittent enforcement rather than none.

**Limits exist but nothing is throttled.**
A rule with `rate=0` counts without blocking, by design — `pelican-man -limits` shows those as `monitor only`. Otherwise check the `ALLOWED` and `SKIPPED` columns: if both are 0, the rule's expression is not matching the jobs you expect. The expression is printed alongside it.

---

## Control algorithm

The dynamic half of the system — how the controller classifies (user, site) pairs green/yellow/red and derives capacity — is described in [docs/control-algorithm.md](docs/control-algorithm.md), along with its tunables.

---

## Building and development

```bash
make build      # both binaries into bin/
make manager    # just pelican-man
make web        # just pelican-web
make test       # unit tests
make vet        # static checks, including build-tagged sources
```

Both binaries take `-version`, stamped from `git describe`.

### Tests

```bash
make test                 # unit tests; no HTCondor needed

# End-to-end against a real HTCondor (condor_master must be on PATH):
go test -tags integration ./integration/...

# The privileged end-to-end test: condor_master starts both daemons as root,
# they drop to the condor user, static rules are installed, and the sandbox
# API serves a registration. Requires root and a condor account.
sudo PELICAN_REQUIRE_ROOT_TEST=1 \
  go test -tags integration -run TestRootStaticRuleEnforcement ./integration/...
```

`PELICAN_REQUIRE_ROOT_TEST=1` turns "cannot run as root" from a skip into a failure, so CI cannot quietly stop covering the privileged path. It runs on every PR in [`.github/workflows/root-integration.yml`](.github/workflows/root-integration.yml).

`TestStaticRuleEnforcement` covers the same rule behavior without root, for a laptop loop.

### Updating test data

Test data is collected from production and sanitized; the sanitized output is excluded from git and must be regenerated:

```bash
make fetch-ap40-sanitized   # collect from ap40.uw.osg-htc.org
make regenerate-golden      # regenerate golden reference files
make update-testdata        # both
```

The redaction process tracks usernames from `Owner`, `AcctGroupUser` and `OsUser`; preserves project names in `AcctGroup` and `ProjectName`; rewrites usernames inside `AccountingGroup` and paths; and keeps a stable `redaction_dict.json` so anonymization is consistent across runs.
