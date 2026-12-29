# PelicanSummary ClassAd Attributes

## Overview

PelicanSummary ClassAds track individual file transfer **attempts** for a specific endpoint and direction. Each transfer attempt (including retries) is counted and measured separately. These ads are published by `pelican-man` to provide visibility into transfer performance at the attempt level.

**Key Distinction**: PelicanSummary ads track *attempts*, not *epochs*. A job epoch may have multiple transfer attempts (e.g., due to retries), and each attempt is counted independently.

## Required Identification Attributes

| Attribute | Type | Description |
|-----------|------|-------------|
| `MyType` | String | Always `"PelicanSummary"` |
| `Name` | String | Unique identifier: `<user>@<site>/<endpoint>/<direction>` |
| `PelicanUser` | String | HTCondor user (Owner attribute) |
| `PelicanSite` | String | Site name (ScheddName attribute) |
| `PelicanEndpoint` | String | Storage endpoint URL (scheme + host) |
| `PelicanDirection` | String | Transfer direction: `"download"` or `"upload"` |

## Federation Attributes

| Attribute | Type | Description |
|-----------|------|-------------|
| `FederationSourcePrefix` | String | Pelican federation source prefix (only for download) |
| `FederationDestinationPrefix` | String | Pelican federation destination prefix (only for upload) |

## Window Attempt Metrics

All window metrics are computed over a rolling time window (typically 10 minutes).

### Counts

| Attribute | Type | Unit | Description |
|-----------|------|------|-------------|
| `WindowAttemptSuccessCount` | Integer | attempts | Number of successful transfer attempts in window |
| `WindowAttemptFailureCount` | Integer | attempts | Number of failed transfer attempts in window |
| `WindowAttemptCount` | Integer | attempts | Total attempts in window (success + failure) |

### Bytes Transferred

| Attribute | Type | Unit | Description |
|-----------|------|------|-------------|
| `WindowAttemptSuccessBytes` | Integer | bytes | Total bytes transferred in successful attempts |
| `WindowAttemptFailureBytes` | Integer | bytes | Total bytes transferred in failed attempts |
| `WindowAttemptBytes` | Integer | bytes | Total bytes transferred in all attempts |

### Duration

| Attribute | Type | Unit | Description |
|-----------|------|------|-------------|
| `WindowAttemptSuccessDurationSec` | Float | seconds | Sum of durations for successful attempts |
| `WindowAttemptFailureDurationSec` | Float | seconds | Sum of durations for failed attempts |
| `WindowAttemptDurationSec` | Float | seconds | Total duration for all attempts |

### Success Rate

| Attribute | Type | Unit | Description |
|-----------|------|------|-------------|
| `WindowAttemptSuccessRate` | Float | ratio | Success rate: `success_count / (success_count + failure_count)` |

## Total Attempt Metrics

All total metrics are cumulative since the daemon started.

### Counts

| Attribute | Type | Unit | Description |
|-----------|------|------|-------------|
| `TotalAttemptSuccessCount` | Integer | attempts | Total successful attempts since daemon start |
| `TotalAttemptFailureCount` | Integer | attempts | Total failed attempts since daemon start |
| `TotalAttemptCount` | Integer | attempts | Total attempts since daemon start |

### Bytes Transferred

| Attribute | Type | Unit | Description |
|-----------|------|------|-------------|
| `TotalAttemptSuccessBytes` | Integer | bytes | Total bytes in successful attempts |
| `TotalAttemptFailureBytes` | Integer | bytes | Total bytes in failed attempts |
| `TotalAttemptBytes` | Integer | bytes | Total bytes in all attempts |

### Duration

| Attribute | Type | Unit | Description |
|-----------|------|------|-------------|
| `TotalAttemptSuccessDurationSec` | Float | seconds | Sum of durations for all successful attempts |
| `TotalAttemptFailureDurationSec` | Float | seconds | Sum of durations for all failed attempts |
| `TotalAttemptDurationSec` | Float | seconds | Total duration for all attempts |

### Success Rate

| Attribute | Type | Unit | Description |
|-----------|------|------|-------------|
| `TotalAttemptSuccessRate` | Float | ratio | Overall success rate: `success_count / (success_count + failure_count)` |

## Window Rate Statistics

Distribution statistics for transfer rates (bytes/sec) of successful attempts in the rolling window.

| Attribute | Type | Unit | Description |
|-----------|------|------|-------------|
| `WindowRateAvgBytesPerSec` | Float | bytes/sec | Mean transfer rate |
| `WindowRateMedianBytesPerSec` | Float | bytes/sec | Median transfer rate (50th percentile) |
| `WindowRateP10BytesPerSec` | Float | bytes/sec | 10th percentile transfer rate |
| `WindowRateP90BytesPerSec` | Float | bytes/sec | 90th percentile transfer rate |

## Metadata Attributes

| Attribute | Type | Unit | Description |
|-----------|------|------|-------------|
| `LastHeardFrom` | Integer | Unix timestamp | Last time this ad was updated |

## Notes

- **Attempt-Level Focus**: All metrics count individual file transfer attempts. If a job epoch has 3 retries, that counts as 3 separate attempts.
- **No Epoch Metrics**: Unlike PelicanLimit ads, PelicanSummary does not track epoch-level information (ClusterID.ProcID.RunInstanceID).
- **No Wall-Clock Times**: Wall-clock calculations (earliest start to latest end) span multiple attempts and are not included at the attempt level.
- **No Control Metrics**: Control loop decisions (error bands, cost bands, limits) apply at the user+site level and are tracked in PelicanLimit ads.
- **Rate Statistics**: Only computed for successful attempts; failures typically have zero or minimal bytes transferred.

# PelicanSandbox: Validation Attributes

`PelicanSandbox` ads (one per input sandbox seen in transfer history) carry these attributes when at least one of the sandbox's objects is an input of an idle job checked in the last validation cycle. See [Input validation](../README.md#input-validation).

| Attribute | Type | Description |
|-----------|------|-------------|
| `ValidationState` | String | Most severe state among the sandbox's checked objects: `not-found`, `denied`, `error`, `pending`, `unknown`, `ok` (most to least severe) |
| `ValidationObjectsChecked` | Integer | Number of the sandbox's objects with a state |
| `ValidationCheckedAt` | Integer | Unix time the check behind `ValidationState` started |
| `ValidationError` | String | `<url>: <detail>` for the object behind `ValidationState`; absent when it is `ok`. The detail is a fixed description and status code; remote response bodies are not included |

A sandbox ad covers every job that reads its objects, whoever owns them. In a namespace that requires a token, a result reflects the credential presented as much as the object, so it sets an object's state only when no job's read of the object returned data in the cycle; the detail then ends `no job's credential read it this cycle`. A credential refused for one owner does not mark an object another owner's credential read.

States:

| State | Meaning |
|-------|---------|
| `ok` | The origin returned the first byte |
| `not-found` | Every listed origin returned 404 (for a job: confirmed by two observations after its submission) |
| `denied` | Every listed origin refused the credential presented, and no job's credential read the object (for a job: refused its only credential, whose issuer or scopes do not cover the object, confirmed by two observations after its submission) |
| `error` | The last check failed transiently (timeout, 5xx, unreachable, other director error); retried |
| `pending` | Not yet checked (rate limited), or a not-found or denied observation awaits confirmation |
| `unknown` | Not decidable: no readable credential, credential expired, origin reads disabled, federation not in `PELICAN_MANAGER_SANDBOX_FEDERATIONS`, no origin accepting direct reads, a non-https origin, an incomplete origin list, the director's own not-found, origins disagreeing, or a refusal that may not concern the credential the plugin presents |

# PelicanSandboxValidation ClassAd Attributes

One ad per schedd summarizing input validation.

| Attribute | Type | Description |
|-----------|------|-------------|
| `MyType` | String | Always `"PelicanSandboxValidation"` |
| `Name` | String | `pelican-sandbox-validation@<schedd>` |
| `ScheddName` | String | Schedd the daemon manages: `PELICAN_MANAGER_SCHEDD_NAME`, else `SCHEDD_NAME`, else `FULL_HOSTNAME` |
| `DaemonStartTime` | Integer | Unix time the daemon started |
| `ValidationMode` | String | `off`, `observing` or `enforcing` |
| `ValidationEnforceUsers` | String | `PELICAN_MANAGER_SANDBOX_VALIDATION_ENFORCE_USERS`, comma separated: the only owners whose jobs enforcing mode holds. Absent when unset (every owner) |
| `ValidationProbe` | Boolean | Whether 1-byte object reads are made |
| `ValidationRequestRate` | Float | Configured outbound requests per second |
| `ValidationConfirmDelay` | Integer | Configured seconds between the two observations a hold needs |
| `ValidationLastCycle` | Integer | Unix time of the last validation cycle |
| `ValidationJobsEvaluated` | Integer | Idle jobs with Pelican inputs in the last cycle |
| `ValidationJobsReady` | Integer | Of those, jobs whose every Pelican input is `ok` |
| `ValidationJobsNotReady` | Integer | Jobs with an input that justifies a hold |
| `ValidationJobsUnknown` | Integer | The rest |
| `ValidationWouldHoldNotFound` | Integer | Last cycle: jobs justifying a hold for a missing object (held or not, per mode and hold limit) |
| `ValidationWouldHoldDenied` | Integer | Last cycle: jobs justifying a hold for a credential that cannot read an object |
| `ValidationWouldHoldOwners` | Integer | Last cycle: distinct owners of jobs justifying a hold |
| `ValidationWouldHoldTopOwners` | List of ads | Last cycle: the 10 owners with the most jobs justifying a hold, most first, each `[ Owner = "<owner>"; Jobs = <n>; NotFound = <n>; Denied = <n> ]` |
| `ValidationNotEnforcedJobs` | Integer | Last cycle, enforcing mode: jobs justifying a hold that were not held because `ValidationEnforceUsers` does not list their owner |
| `ValidationWouldHoldNotFoundTotal` | Integer | Since daemon start: jobs that came to justify a hold for a missing object, each counted once per verdict (reason and input), however many cycles it lasts |
| `ValidationWouldHoldDeniedTotal` | Integer | Since daemon start: the same, for a credential that cannot read an object |
| `ValidationNotEnforcedTotal` | Integer | Since daemon start: of those, verdicts not acted on because the owner is not in `ValidationEnforceUsers`, counted once per job and verdict |
| `ValidationInputsOK` | Integer | Last cycle: job inputs in state `ok` |
| `ValidationInputsNotFound` | Integer | Last cycle: job inputs in state `not-found` (holdable for that job) |
| `ValidationInputsDenied` | Integer | Last cycle: job inputs in state `denied` |
| `ValidationInputsError` | Integer | Last cycle: job inputs in state `error` |
| `ValidationInputsPending` | Integer | Last cycle: job inputs in state `pending` |
| `ValidationInputsUnknown` | Integer | Last cycle: job inputs in state `unknown` |
| `ValidationHeldTotal` | Integer | Jobs held since daemon start |
| `ValidationHeldNotFoundTotal` | Integer | Of those, jobs held for a missing object |
| `ValidationHeldDeniedTotal` | Integer | Of those, jobs held for a credential that cannot read an object |
| `ValidationHoldFailuresTotal` | Integer | Failed hold calls since daemon start |
| `ValidationDirectorQueriesTotal` | Integer | Director lookups since daemon start |
| `ValidationProbesTotal` | Integer | 1-byte origin reads since daemon start |
| `ValidationRateLimitedTotal` | Integer | Checks deferred by the request rate since daemon start |
| `ValidationTransientErrorsTotal` | Integer | Checks that ended in a transient failure since daemon start |
| `ValidationRecentHolds` | List of ClassAds | The last 20 hold calls, newest first; absent before the first. Each has `Time` (Unix time), `Jobs` (space-separated job IDs, at most 20), `JobCount` (jobs asked for), `Held` (jobs the schedd held), `Reason` (the hold reason) and, when the call failed, `Failure`: `locate-failed` (the schedd could not be located), `denied` (the schedd refused the hold), `nothing-held` (no job matched: they started or changed meanwhile), `timeout`, or `error` (anything else). The error itself is in pelican-man's log |

# PelicanShadowHook ClassAd Attributes

One ad per schedd counting the shadow hook API's work. Counters are since daemon start.

| Attribute | Type | Description |
|-----------|------|-------------|
| `MyType` | String | Always `"PelicanShadowHook"` |
| `Name` | String | `pelican-shadow-hook@<schedd>` |
| `ScheddName` | String | Schedd the daemon manages: `PELICAN_MANAGER_SCHEDD_NAME`, else `SCHEDD_NAME`, else `FULL_HOSTNAME` |
| `DaemonStartTime` | Integer | Unix time the daemon started |
| `HookRequestRate` | Float | Configured outbound requests per second |
| `HookTimeBudget` | Integer | Configured seconds per hook request |
| `HookRequestsTotal` | Integer | Hook requests answered |
| `HookDeniedTotal` | Integer | Requests refused: the caller's uid does not own the job |
| `HookBudgetExpiredTotal` | Integer | Requests answered partially because the time budget ran out |
| `HookCachesChosenTotal` | Integer | Caches placed in `PelicanPreferredCaches` |
| `HookPinsCapturedTotal` | Integer | Cache TLS handshakes whose key pins were recorded |
| `HookChecksumsObtainedTotal` | Integer | Origin checksums obtained |
| `HookPrestagesStartedTotal` | Integer | Prestage requests sent to caches |
| `HookPrestagesDoneTotal` | Integer | Prestage requests that ended in success |
| `HookPrestagesSkippedTotal` | Integer | Prestages not sent: concurrency cap or rate limit |
| `HookCacheMismatchesTotal` | Integer | Cache checksums that differed from the origin's |
| `HookFailuresIssuedTotal` | Integer | Answers that set `HookStatusCode` |
| `HookRateLimitedTotal` | Integer | Outbound requests not made because the rate limit would pass the deadline |
| `HookOutboundRequestsTotal` | Integer | Outbound requests made |
| `HookHintNotHonoredTotal` | Integer | Director answers that ignored the EP's location hint |
| `HookAnswersOKTotal` | Integer | Answers with status `ok` |
| `HookAnswersPartialTotal` | Integer | Answers with status `partial`: the time budget ran out |
| `HookAnswersFailedTotal` | Integer | Answers with status `failed`: a provable checksum mismatch |
| `HookAnswersDeniedTotal` | Integer | Answers with status `denied` |
| `HookAnswersUnknownJobTotal` | Integer | Answers with status `unknown-job` |
| `HookAnswersErrorTotal` | Integer | Answers with status `error` |
| `HookInputsTotal` | Integer | Single-object Pelican inputs prepared |
| `HookChecksumsReportedTotal` | Integer | Objects answered with an origin checksum |
| `HookChecksumLookupsFailedTotal` | Integer | Origin checksum lookups that ended without a checksum (error, or origins disagreeing) |
| `HookLastAnswerTime` | Integer | Unix time of the last answer; absent before the first |
| `HookLatencySamples` | Integer | Answers the latency attributes cover: the last 1000 at most |
| `HookLatencyP50Seconds` | Float | Median seconds from a request's arrival to its answer; absent before the first answer |
| `HookLatencyP90Seconds` | Float | 90th percentile of the same |
| `HookLatencyMaxSeconds` | Float | Longest of the same |

The `unavailable` status is the hook's own, sent when it cannot reach `pelican-man`; it is not counted here.

# PelicanManager ClassAd Attributes

One ad per schedd describing the daemon itself, published every advertise cycle.

| Attribute | Type | Description |
|-----------|------|-------------|
| `MyType` | String | Always `"PelicanManager"` |
| `Name` | String | `pelican-man@<schedd>` |
| `ScheddName` | String | Schedd the daemon manages: `PELICAN_MANAGER_SCHEDD_NAME`, else `SCHEDD_NAME`, else `FULL_HOSTNAME` |
| `DaemonStartTime` | Integer | Unix time the daemon started |
| `PelicanManagerVersion` | String | The daemon's version |
| `LastAdvertiseTime` | Integer | Unix time this ad was built |
| `AdvertiseInterval` | Integer | Configured seconds between advertise cycles |
| `PollInterval` | Integer | Configured seconds between poll cycles |
| `RateLimitMode` | String | `PELICAN_MANAGER_ENFORCEMENT_MODE`: `enforcing` or `observing` |
| `SandboxValidationMode` | String | `off`, `observing` or `enforcing` |
| `ShadowHookMode` | String | `on` when the shadow hook API is served, else `off` |
