# Results

Run `backtest`, language `en`, 15 days: 2026-11-15 to 2026-11-29 (UTC). Regenerate with `python -m eval.backtest` (see its docstring).

Backtest: alerts were recomputed from converted history with the detector's rule (default baseline for topics without a learned one). Baselines were learned only from the days before the first scored day.

Revert-like edits (undo, rollback, vandalism cleanup) were not counted by the detector, and delay is replayed the same way.

| Measure | WikiPulse | Edit-count baseline, 13+ edits (+9% volume) |
|---|---|---|
| Alert topics per day | 31.5 | 34.4 |
| Recall, all portal articles | 1.6% (1430 articles) | 0.1% |
| Recall, detectable articles | 4.4% (518 articles) | 0.2% |
| Delay, all alerts (median / 90th pct) | 9.6 / 12.5 min (n=473) | 9.5 / 13.2 min (n=516) |
| Delay, portal-confirmed alerts | 9.7 / 12.1 min (n=19) | n/a |
| Alerts that are on the portal (lower bound of precision) | 6.1% | 0.0% |

A baseline threshold lands within 10% of WikiPulse's volume.
Portal titles resolved to a Wikipedia page: 1320 of 1321 (99.9%).

## How much could any burst detector catch?

Of the 1430 portal articles, how many had a 15-minute window with at least k edits on their portal day or the next (an upper bound on recall for a detector that needs k edits):

| k edits in 15 minutes | 1 | 3 | 5 | 8 | 10 | 15 |
|---|---|---|---|---|---|---|
| Articles | 518 (36.2%) | 121 (8.5%) | 49 (3.4%) | 19 (1.3%) | 8 (0.6%) | 1 (0.1%) |

Alert topics per day by language (WikiPulse): de 8.7, en 31.5, es 4.6, fr 2.8.

## Definitions
- **Recall**: share of portal articles with an alert window starting on the portal date or the next UTC day. Ongoing-story labels (link-only bullets, whose text equals the title) are excluded. *Detectable* means the article had at least one edit in a 15-minute window starting on those two days, in our archive. An article matches under its portal title or its current canonical title, because pages get renamed.
- **Delay**: minutes from the first edit in the alert's first window of the day to the edit that made it fire, computed from the archive in event time.
- **Alert topics per day**: distinct topics with a window starting that day.
- **Edit-count baseline**: alert when an English topic has at least N edits in 15 minutes (no editor counts, no baselines).
