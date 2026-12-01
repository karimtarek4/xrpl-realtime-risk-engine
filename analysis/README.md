# Analysis

One-off scripts for exploring payment data before setting risk thresholds.

## explore_payments.py

Reads all validated payments from `xrpl.payments` and computes the distribution
of three per-account velocity features over 10-minute windows:

- **`payment_count`** — how many payments an account sends in a window
- **`total_amount_xrp`** — total XRP moved in a window
- **`unique_destinations`** — how many distinct recipients in a window

For each feature it prints p50, p90, p95, p99, p99.9 and max. The goal is to
understand what normal looks like on the network, then pick thresholds from the
data — for example, flagging accounts above p95 as elevated and above p99 as
high risk. Those numbers go into `risk_engine/thresholds.yml`.

Output is saved to `data/speed_layer/analysis/distributions.txt`.

```bash
make explore
```
