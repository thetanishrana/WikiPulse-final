# Results

Run `live`, language `en`, 6 days: 2026-12-01 to 2026-12-06 (UTC). Regenerate with `python -m eval.metrics` (see the module docstring for the exact command and definitions).

Alerts before 2026-12-04T21:46Z used the default baseline; later alerts used the learned baselines.

| Measure | WikiPulse | Edit-count baseline, 9+ edits (+24% volume) | Edit-count baseline, 10+ edits (-14% volume) |
|---|---|---|---|
| Alert topics per day | 101.2 | 125.2 | 87.2 |
| Recall, all portal articles | 0.7% (441 articles) | 0.4% | 0.2% |
| Recall, detectable articles | 1.8% (169 articles) | 1.2% | 0.6% |
| Delay, all alerts (median / 90th pct) | 6.4 / 11.9 min (n=607) | 9.0 / 13.0 min (n=751) | 9.3 / 13.2 min (n=523) |
| Delay, portal-confirmed alerts | 10.6 / 13.2 min (n=3) | 11.4 / 11.8 min (n=2) | 11.0 / 11.0 min (n=1) |
| Alerts that are on the portal (lower bound of precision) | 1.7% | 0.4% | 0.4% |
| Precision from labels | 22.6% (12 real, 41 not an event, 21 unsure of 74 labeled, 95% CI 13.5% to 35.5%) | not labeled | not labeled |

No whole-number threshold lands within 10% of WikiPulse's volume, so the two nearest are shown.
Portal titles resolved to a Wikipedia page: 482 of 482 (100.0%).

## How much could any burst detector catch?

Of the 441 portal articles, how many had a 15-minute window with at least k edits on their portal day or the next (an upper bound on recall for a detector that needs k edits):

| k edits in 15 minutes | 1 | 3 | 5 | 8 | 10 | 15 |
|---|---|---|---|---|---|---|
| Articles | 169 (38.3%) | 33 (7.5%) | 10 (2.3%) | 2 (0.4%) | 1 (0.2%) | 1 (0.2%) |

Alert topics per day by language (WikiPulse): de 9.2, en 101.2, es 15.3, fr 5.3.

## Definitions
- **Recall**: share of portal articles with an alert window starting on the portal date or the next UTC day. Ongoing-story labels (link-only bullets, whose text equals the title) are excluded. *Detectable* means the article had at least one edit in a 15-minute window starting on those two days, in our archive. An article matches under its portal title or its current canonical title, because pages get renamed.
- **Delay**: minutes from the first edit in the alert's first window of the day to the edit that made it fire, computed from the archive in event time.
- **Alert topics per day**: distinct topics with a window starting that day.
- **Edit-count baseline**: alert when an English topic has at least N edits in 15 minutes (no editor counts, no baselines).
