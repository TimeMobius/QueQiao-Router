# Calibrated shadow replay

This is a compiled Rust observer for CacheWeave chat traffic. It never changes
the selected backend, sends an inference or tokenizer request, acquires a lease,
or updates the router's prefix index. Leave QUEQIAO_RESEARCH_SHADOW unset to
disable it. Set it to inline YAML before starting the gateway. The example
names below must match the model and the entire two-backend pool. This observer
takes precedence over QUEQIAO_JOINT_SHADOW on the matched pool.

```yaml
model: replay-9b
backends:
  - name: small
    preset: N_Q_TPOT
    forecast_9b: true
  - name: large
    preset: N_Q_TPOT
manifest: /private/replay.jsonl
```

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
  Normal slow gateway polling cannot satisfy this contract. No resampling,
  added probes or change to gateway polling is performed. Request TPOT uses
  the change in request-level sum and count between existing probes in seconds.
  Sampling windows can therefore differ from training.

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
key isolate session and prefix digests. Never commit the input file. Startup
loads it once in a background worker (64 MiB, 65536 rows, 262144 IDs per row).
Wait for shadow_manifest_ready before measuring. Unmatched prompts produce
shadow_no_token_record. A failed attempt, cancellation, absent usage or a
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
Completed hits require a whole chained block before the final input token.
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
