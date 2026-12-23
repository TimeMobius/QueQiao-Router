# Joint cache shadow strategy

Select `joint_cache` in the gateway YAML. Only `mode: shadow` is accepted.
The strategy delegates the live order to CacheWeave and scores alternatives
on actual chat attempts. Suggestions cannot reorder retries, acquire breaker
leases or modify responses. Other strategies attach no joint observer. There
are no environment switches. To disable, restore the previous strategy and
remove the joint_cache section.

Choose exactly one of `research` and `estimated`. Model and backend names
must match the entire candidate pool. A mismatch keeps baseline routing.

```yaml
load_balancing:
  strategy: joint_cache
  joint_cache:
    mode: shadow
    research:
      model: replay-9b
      backends:
        - name: small
          preset: N_Q_TPOT
          forecast_9b: true
        - name: large
          preset: N_Q_TPOT
      # manifest: /private/replay.jsonl
```

For live chat without a token manifest, the estimated variant uses message
boundaries and counts text bytes in strings and content arrays. Image parts,
tool calls with null content and template kwargs contribute to the digest.
It makes no token estimate for non-text payloads. The following numbers are
synthetic smoke-test values. Replace them with deployment calibrations.

```yaml
load_balancing:
  strategy: joint_cache
  joint_cache:
    mode: shadow
    estimated:
      model: demo
      ceiling: 0.05
      slack: 0.01
      min_gain: 1024
      pending_probability: 0.5
      return_probability: 0.2
      bytes_per_token: 3.2
      ttl_secs: 60
      profiles:
        a: &backend
          weights: [1, 1, 0]
          scales: [16, 8, 1]
          max_waiting: 8
          risk: [[0, 0], [300, 1]]
          eviction: [[0, 0], [8192, 1]]
        b: *backend
```

The estimated observer uses running count, waiting count and request TPOT
in seconds. It converts the weighted load to risk with monotone knots.
Within the risk ceiling and slack, a cache candidate must improve on the
lowest-risk backend by more than min_gain tokens after eviction loss.
Compare joint_shadow and joint_shadow_completed by id.

## Calibrated research pair


The order is significant. Index 0 models the constrained cache and index 1
the larger cache. Use the same tokenizer and chat template on both sides.
The experiment used Qwen3.5-9B and 128/972 engine blocks. The observer's
1024-token units and 44–48 pressure interval are algorithm parameters, not
physical engine block counts. Check deployment compatibility before analysis.

## Load and queue forecast

research.json stores aggregate parameters only. Each term contains the feature,
coefficient, reference scale, observed minimum and maximum in that order.
The score is 100 times the sum of coefficient times log1p(feature / scale).
Missing features, violated zero-queue conditions and extrapolation give None.

* A and B use the two log1p__NQP fits from modeling evidence 1.1.0.
* N_plus_TPOT, N_and_Q, N_Q_TPOT and N_plus_Q come from the frozen 9B queue
  comparison. N_plus_Q transforms the total count once.
* source_A, small_9b, full_9b, count_9b and tpot_9b reproduce transfer fits.
* The optional 10-second queue forecast uses the frozen 9B logistic model.
  It requires six samples spaced 0.5–1.5 seconds apart and no current queue.
  The strategy starts independent GET /metrics probes on the first matching
  pool. Each backend gets one additional probe every eight seconds, or every
  second with forecast_9b enabled. The original CacheWeave cadence is unchanged.
  Probes use a 900 ms timeout and a 4 MiB response limit. Missing or irregular
  samples suppress the forecast. TPOT uses deltas of request-level counters.
  Verify the actual cadence and window against your deployment before analysis.
  If a vLLM engine reports prefix caching disabled, the entire matched pool
  stops emitting reuse suggestions until configuration reload. This prevents
  earlier cache entries from being reused after a restart. Load-only mode
  and queue prediction remain available. A missing cache flag is unknown.

## Trusted replay input

Omit manifest for load-only observation. For cache replay use a private UTF-8
JSON Lines file. Generate ids offline with the exact upstream chat template,
including its generation prompt. A synthetic row illustrating the schema is

```json
{"body":{"model":"replay-9b","messages":[{"role":"user","content":"demo"}]},"session":"s1","turn":1,"ids":[15,16,17]}
```

Use one unique final upstream prompt per row. The lookup hashes the model,
messages, tools, template options and other fields listed in fingerprint().
Keep any additional formatting options fixed. Session identifiers are local,
turns start at one. Authorization, API key, tenant, cache salt and prompt cache
key isolate session and prefix digests. Never commit the input file. Configuration
loading validates the calibration and reads the manifest (64 MiB, 65536 rows,
262144 IDs per row). A successful gateway configuration reload creates fresh
state and rereads the file. Editing the manifest alone does not trigger a
reload. Existing attempts retain the old state until completion. Invalid
profiles and unreadable or ambiguous manifests fail configuration loading.

Without a manifest, shadow_load_only records load. A missing manifest row
increments joint_cache_dropped with reason no_token_record and emits no
shadow_load. Busy history locks, capacity limits and unsupported prompts
also increment the per-configuration counter and log the reason and total.
A failed attempt, cancellation, absent usage or a
prompt token count mismatch cannot commit cache history. Enable upstream
stream usage reporting for the replay. A matching count alone cannot verify
token identity. Restart between independent trials.

## Reading observations

Join shadow_load, shadow_reuse and shadow_completed by id. Only actual attempts
contribute history. Keep trials within the 2048-entry dispatch and completion
windows. Exclude incomplete trials with missing prompts, missing queue snapshots,
busy history or unverified completions. Timing comes from gateway observations,
including asynchronous stream parsing. The first nonempty content delta releases
estimated prefill work. Reasoning and empty chunks do not. Nonstreaming work
remains until completion.

The return table comes from adapt9 (18616 sessions and 90859 events). It uses
turn groups 1, 2–4 and 5+ and the last lag bin no greater than the arrival gap.
For each backend, completed hits use the longest shared chain of whole
1024-token blocks before the final input token. Repeating a 2048-token
prompt can therefore reuse one block, and repeating 2049 can reuse two.
A shorter prompt or a changed suffix can still match earlier blocks.
Each completion retains its block digests as one history entry with one
age stamp. Overlapping histories are never added together.
Pending overlap receives weight 0.75. Session affinity uses half the immediate
return prior. Expected displacement integrates the incremental exposure over
44–48 blocks. Scores and suggestions are ordered as follows.

1. Fixed pending and queue penalty divided by eight.
2. Dynamic denominator equal to total pending plus waiting clipped to [2,8].
3. Count of attempts awaiting first content plus waiting, divided by eight.
4. Outstanding estimated uncached input in 1024-token units plus waiting,
   divided by eight. This experimental measure does not track engine progress.

Ties favor index 1 except in the alternating greedy comparator. The optional
gate mapping takes risk (two arrays of increasing [load, risk] knots in backend
order), ceiling and slack in [0,1]. Supply locally measured curves for the
same service objective. No cross-instance conversion is assumed. joint is
absent or None without two supported risk estimates or when both exceed
the ceiling. Otherwise maximize score 4 among backends below both the ceiling
and the minimum risk plus slack. Shadow decisions alone cannot establish
latency improvements or realized cache savings.


## Failure handling

An HTTP success carrying a non-null error or an error finish reason cancels
the observation. The same rule applies to stream events even when followed
by a usage chunk or a normal end marker. Unparseable stream events invalidate
only the observer. In estimated mode a successful response without usage
still uses the estimated size. Research replay requires matching prompt usage.
A chat with no user message uses the full message digest for session grouping
in estimated mode. Include these cases when evaluating coverage.
