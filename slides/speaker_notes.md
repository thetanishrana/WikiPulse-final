# WikiPulse pitch: speaker notes and timing


Deck: `slides/presentation.pptx`, 12 slides. The notes below are identical to the notes embedded in the deck.

## Timing breakdown (slot confirmed: 13 minutes)

Estimated at about 0.43 seconds per word (the same pace as the previous version of these notes), counting the spoken text only, not the source lines.

| # | Slide | Words | Est. speaking time | Cumulative |
|---|---|---:|---:|---:|
| 1 | Title and value proposition | 82 | 0:35 | 0:35 |
| 2 | Problem | 100 | 0:43 | 1:18 |
| 3 | Market opportunity | 113 | 0:48 | 2:06 |
| 4 | Why Wikipedia | 100 | 0:43 | 2:49 |
| 5 | Solution and workflow | 118 | 0:51 | 3:40 |
| 6 | Product view | 121 | 0:52 | 4:32 |
| 7 | Architecture | 121 | 0:52 | 5:24 |
| 8 | Results: recall and delay (backtest and live week) | 160 | 1:09 | 6:33 |
| 9 | Results: precision and noise | 136 | 0:58 | 7:31 |
| 10 | TextEvent extensibility and Bluesky | 121 | 0:52 | 8:23 |
| 11 | Insights and limitations | 115 | 0:49 | 9:12 |
| 12 | Roadmap and closing | 118 | 0:51 | 10:03 |
| | **Total** | **1405** | **10:03** | |

The talk runs about 9:58 against a 13:00 slot, which leaves about 3:02 for questions and for the live demo if you want one. It is inside the 11:03 speaking budget (85% of the slot) with about 1:05 to spare.

### If the slot changes (scale each slide proportionally)

| Slot | Speaking budget (about 85% of slot, rest for Q&A) | Scale vs. current notes |
|---|---|---:|
| 8 min | 6:48 | 0.68x |
| 10 min | 8:30 | 0.85x |
| 13 min (confirmed slot) | 11:03 | 1.11x |
| 15 min | 12:45 | 1.27x |
| 20 min | 17:00 | 1.69x |

If the slot gets shorter, cut slides 4 (Why Wikipedia) and 7 (Architecture) to one sentence each and fold slide 9 into slide 8. With the 13-minute slot there is room for the live demo (`scripts/demo_replay.sh`, about 2 minutes) after slide 6 if you shorten nothing else: the talk plus the demo is about 11:58, which fits the slot but goes past the 11:03 speaking budget and leaves about 1:02 for questions.

## Validation notes

- Every figure in the deck comes from `docs/report.md` or the files it cites; the sources for each slide are listed under its notes.
- Market figures (slide 3) are external and marked as such in the report, with assumptions flagged.
- The Bluesky collector (slide 10) does not exist in the repo; the deck says so.
- The repo has no product screenshots. The story card on slide 6 is an illustrative rendering of a real alert; replace it with a screenshot of `http://localhost:8000/?run=demo` after `scripts/demo_replay.sh` if you want a live capture.
- Report sections 6.1 and 7 use the same 6 days, alerts and 441 portal articles (regenerated 2026-12-09), so their counts agree.
- Slide 8 also shows the 15-day backtest (Nov 15 to 29, 1,430 portal articles). Its figures come from `docs/results/backtest_2026-11-15_2026-11-29.json` and the `_no_reverts` file, summarized in `docs/numbers.md`. The edit-count rule it is compared with runs about 20% more alerts (10+ edits) and 9% more (13+ edits, reverts ignored) than WikiPulse, so "same volume" means roughly matched, not exact; the slide footnote says so.
- Slide 6 describes the live page's warning: it appears when the detector stops reporting or no new edits arrive for 10 minutes (`web.stale_event_minutes` in `config.yaml`).

## Notes by slide

### Slide 1: Title and value proposition (about 0:35)

Good afternoon. WikiPulse watches Wikipedia's public edit stream and turns sudden bursts of editing into ranked, multilingual stories within minutes. It runs on four languages, English, Spanish, German and French, and when it fires, the median delay from the first edit in the window is about 9.6 minutes. I want to be straight about where we are: the engineering works end to end and is tested, while the detector's quality is the open question. I will show you the evidence either way.

*Sources: docs/report.md §1, §6.1*

### Slide 2: Problem (about 0:43)

Newsrooms, analysts and risk teams want to know something is happening before it shows up in the feeds they already watch. Wire services, social media and search trends each tend to be paywalled, noisy, or biased toward what one platform's users talk about. So our question is narrow: can the rate of collaborative editing on an encyclopedia be an early, language-aware signal that a real event is underway? Our intended users are analysts and journalists who want one ranked list of what is heating up right now, with country and Wikidata enrichment, and a view of which languages react first.

*Sources: docs/report.md §2; docs/PLAN.md*

### Slide 3: Market opportunity (about 0:48)

A framing note first: the repo contains no market research of ours, so everything on this slide is external and was checked on December 8th. Published 2026 estimates put media monitoring and social listening at roughly six to seven point three billion dollars, growing ten to twelve percent a year. That is the whole category, mostly brand and PR monitoring, so please do not multiply it into a forecast. Our wedge is independent journalists, regional newsrooms and OSINT researchers who are priced out of enterprise tools. The three price tiers are hypotheses and no customer has been interviewed. Given our results, the free or open-source tier is the only defensible first step today.

*Sources: docs/report.md §2 (external sources, checked 2026-12-08; not repo data)*

### Slide 4: Why Wikipedia (about 0:43)

Why Wikipedia as the sensor? Six reasons, all visible in the code. It is an open, free, real-time stream with resumable event IDs. Every event carries structured metadata, so there is no scraping. It is multilingual by construction, and Wikidata links the same item across languages. The Current Events portal gives us free ground truth. Editors are hashed at ingestion and we only need distinct counts, not identities. And we can replay history through the identical job. The trade-off is real: edits lag events, many notable events attract few edits, and a lot of activity is maintenance rather than news.

*Sources: docs/report.md §3*

### Slide 5: Solution and workflow (about 0:51)

Here is the whole method. Each edit becomes a source-agnostic TextEvent. Spark counts edits and distinct human editors per topic in fifteen-minute windows, sliding every five minutes. A window alerts when at least three distinct non-bot editors are involved and the score is at least four, where score is the edit count minus the topic's baseline mean, divided by its standard deviation with a floor of one. One honest detail: learned baselines barely change this, because only 48 of about 46,000 have a deviation above the floor. In practice the rule is at least five edits by three humans in fifteen minutes. The same Spark job runs live and in backtests, so what we measure is what ships.

*Sources: docs/report.md §4; config.yaml*

### Slide 6: Product view (about 0:50)

This is what a user sees. Alerts about the same subject in different languages merge into one story, ranked by how many people are editing, with a boost per extra language and a fade as it goes quiet. Each story explains itself: how many different people, how many edits, against a normal quarter hour. Routine pages such as sports seasons, tournaments and lists are hidden by default, and the page warns if the detector stops reporting or no new edits arrive for 10 minutes, so silence is not mistaken for a calm world. One caveat: the repo has no screenshots, so this card is an illustrative rendering of a real alert from November 30th, not a capture of the live page.

*Sources: web/static/app.js, web/app.py; docs/report.md §4; snapshots alerts.jsonl (real alert, 2026-11-30)*

### Slide 7: Architecture (about 0:49)

Architecture, left to right. A collector reads the Wikimedia stream, filters to articles in four languages, hashes editors and publishes TextEvents to Kafka. Spark Structured Streaming scores windows against baselines and writes alerts to Kafka and MongoDB, upserted so retries never duplicate. A FastAPI page reads MongoDB. Below, a Parquet archive feeds the baselines job, and an evaluation lab replays history through the same job and scores it against the portal. Engineering evidence: 293 tests pass on fixtures with no Kafka or internet and CI is green; a month of history, 5.36 million rows across English, Spanish, German and French, validated with none invalid; and the MapReduce versus Spark benchmark shows no meaningful difference, 50.7 versus 52.2 seconds, on one machine.

*Sources: docs/report.md §4, §5; docs/benchmarks.md*

### Slide 8: Results: recall and delay (about 0:42)

Now the results. First, a backtest on 15 days of history, November 15 to 29, covering 1,430 portal articles: WikiPulse caught 5.0 percent of the 518 detectable ones, 26 articles, against 1.5 percent for an edit-count rule at the same volume. With reverts ignored it is 4.4 percent, 23 articles, against 0.2 percent, at about 31 alerts a day. The live week is the small version: six days of live English data, scored against the Wikipedia Current Events portal. Against a plain edit-count baseline at similar alert volume, WikiPulse is ahead but in the same range: 0.7 percent recall on all 441 portal articles versus 0.4, and 1.8 percent versus 1.2 on the 169 detectable ones. When it fires, it is fast: median 6.4 minutes and 90th percentile 11.9, against 9.0 and 13.0 for the baseline. Delay for portal-confirmed alerts rests on only three alerts, so treat it as anecdotal. We will not dress this up: recall is very low.

*Sources: docs/report.md §6.1; docs/results.md; docs/backtest.md; docs/backtest_no_reverts.md; docs/numbers.md*

### Slide 9: Results: precision and noise (about 0:52)

Precision first. In our hand-labeled sample of 100 alerts, judged by two people, 13 of the 70 judged were real: 18.6 percent, with an interval of 11 to 29. That is the unfiltered detector. The revert filter, live since December 8th, cut alert topics per day from 132.6 to 41.8 at the same recall. A replay on the old labels suggested it also raised precision, to 61 to 73 percent. But when we labeled every alert the filtered detector raised from December 8th to 10th, 65 topics, one labeler, 5 of the 31 judged were real: 16 percent, with an interval of 7 to 33. So we do not claim the filter makes alerts more accurate. It makes the feed about two thirds shorter and keeps most of what we recalled; precision is low either way.

*Sources: docs/report.md §6.3, §6.4, §6.5; labels/labeling_results_drop_unsure.json, labels/labels_filtered_tanish.csv*

### Slide 10: TextEvent extensibility and Bluesky (about 0:52)

The business value of the TextEvent contract is that a new stream costs one collector. Nine required fields: ID, source, times, language, topic, hashed user, bot flag and action. Everything downstream, from the Kafka key to the Parquet partitions, baselines and alert IDs, keys off that shape. Bluesky is mapped in the contracts doc and sketched in the report, but to be clear, no Bluesky collector exists; it is a stretch goal. Unchanged downstream would be the Kafka key, windows, archive and distinct-user counting. Before shipping we would fix four things: unique event IDs per post and topic, because deduplication would drop a second hashtag; keep the revert filter off post text; add a bot signal; and set thresholds per source.

*Sources: docs/report.md §10; docs/CONTRACTS.md; common/schema.py*

### Slide 11: Insights and limitations (about 0:49)

The key insight explains the low recall. Of 441 portal articles, 38 percent had even one edit in a 15-minute window on their day, and only about 7.5 percent had three or more. So any detector needing a three-edit burst has a ceiling near 7.5 percent, and most notable events simply do not create bursts. Other findings, all small-sample: English alerted first on all three topics alerted in several languages, and among topics with a country, the United States leads at 35 percent. Limitations: six live days plus a 15-day backtest, English-only recall, a curated English ground truth that undercounts real events, thin baselines, and category rankings that rest on one to three alerted articles.

*Sources: docs/report.md §6.2, §7, §8*

### Slide 12: Roadmap and closing (about 0:51)

Where next, ordered by expected impact. One: fix the target, with a second ground-truth source and a larger labeled sample under a clearer rubric. Two: make the revert filter the default everywhere and re-tune thresholds over a longer, uniform period. Three: add features beyond counts, such as edit-size change, edit-summary keywords and cross-language co-alerts. Four: add a second stream through TextEvent, starting with Bluesky, to test whether combining sources lifts recall. To close: today we have a complete, tested pipeline and an honest evaluation. The next step is a free or open-source tier with journalists and OSINT researchers, who can tell us whether the signal is worth paying for. Thank you, and I am happy to take questions.

*Sources: docs/report.md §9; §2 (free tier conclusion)*
