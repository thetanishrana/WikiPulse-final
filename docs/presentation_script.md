# WikiPulse: project presentation script (13 minutes)

Framing: this is a Big Data course project (NYU CS-GY 6513), not a product pitch. The story is: a real question, a real big-data pipeline, a careful evaluation, and honest findings.

One minute per slide, one minute for the demo. Read it out loud once; each slide is about 120 to 140 words, which is roughly one minute at a calm pace.

| Minutes        | Who    | Slides     |
| -------------- | ------ | ---------- |
| 0:00 to 3:00   | Neha   | 1, 2, 3    |
| 3:00 to 6:00   | Het    | 4, 5, 6    |
| 6:00 to 7:00   | Tanish | LIVE DEMO  |
| 7:00 to 10:00  | Tanish | 7, 8, 9    |
| 10:00 to 13:00 | Gavin  | 10, 11, 12 |

Order check: after Het's slide 6 (the story page), the demo shows that same page for real. Then Tanish goes back to the slides at 7.

**Slide wording to change if you can:** slide 1's footer says "Product pitch to stakeholders"; change it to "Final project presentation". Slide 3's title and tiers read like a pitch; the script treats that slide as context only.

**One more fix:** slides 1 and 7 say "293 tests". The repo now has 324. The scripts below say "over three hundred" so nobody is wrong out loud. Change the slides if you can.

---

## NEHA (slides 1, 2, 3)

### Slide 1: Title (1 min)

"Good evening, everyone. We are Neha, Tanish, Het, and Gavin, and this is our Big Data project: WikiPulse.

The question behind it: can we detect breaking world events just from the way people edit Wikipedia? So we built a system that watches Wikipedia's public edit stream, live, and turns sudden bursts of editing into ranked stories within minutes. It runs on four languages: English, Spanish, German and French.

Three numbers to hold on to. Four languages, live right now. When an alert fires, the median delay from the first edit is under ten minutes. And over three hundred automated tests pass.

In the next thirteen minutes we will show you the question, the pipeline we built, a live demo, and what we found when we tested it honestly."

### Slide 2: The problem (1 min)

"Here is the problem we picked. People who follow the news, such as analysts and journalists, want to know that something is happening before it shows up in the feeds they already watch.

The usual sources each have a weakness. Wire services are paywalled. Social media is noisy, with signal mixed in with chatter. And every platform is biased toward whatever its own users talk about.

So we asked one narrow research question: can the rate of collaborative editing on an encyclopedia be an early, language-aware signal that something real is happening?

It is a good big-data question, because answering it needs a live stream, a lot of history, and a fair way to measure the result. That is what we built."

### Slide 3: Why it is worth studying (1 min)

"Is this worth studying? Monitoring the news is a big field. Published estimates put media monitoring and social listening at roughly six billion dollars or more, growing around ten percent a year. These are external numbers, not our results.

What matters for us is the gap. The tools that do this well are expensive, tens of thousands of dollars a year for the top ones. Journalists at small desks, researchers and open-source analysts mostly cannot afford them.

An open signal built on a free public source could serve them. That is where a project like this could go.

But we want to be clear: this is a course project, not a product. We have not interviewed users, so we treat these as ideas, not findings. What we can show are the system and the measurements. Next, Het explains why Wikipedia is a good sensor."

---

## HET (slides 4, 5, 6)

### Slide 4: Why Wikipedia (1 min)

"Thanks, Neha. Why Wikipedia as our sensor? Six reasons.

One: it is an open, free, real-time stream, with resumable event IDs. Our collector survives disconnects and picks up where it left off. We checked: over ten days, the longest gap in the English data was fourteen seconds.

Two: every event is already structured, with title, language, editor, bot flag and edit summary. No scraping.

Three: it is multilingual by design, and Wikidata links the same topic across languages.

Four: Wikipedia's Current Events portal gives us free ground truth to test against.

Five: privacy. Editor names are hashed the moment they enter our system.

Six: we can replay history, so every result is repeatable.

We also state the trade-off up front: edits lag events, and many events never attract edits."

### Slide 5: How it works (1 min)

"Here is the whole method, and it is one rule.

Each edit becomes a standard event. Spark counts edits and distinct human editors per topic, in fifteen-minute windows that slide every five minutes. A window raises an alert when at least three different humans are involved and the activity scores at least four against that topic's normal level.

In practice that means at least five edits by three people in fifteen minutes.

Three design choices I am proud of. One engine: the exact same Spark job runs live and in our backtests, so what we measured is what we ship. We checked that it matches exactly. Two: alerts are idempotent, so retries and replays never create duplicates. Three: enrichment, like country, is best effort and never blocks an alert.

Next: what the user actually sees."

### Slide 6: The story page (1 min)

"This is what a user sees. Alerts become ranked stories a team can scan in seconds.

Each story explains itself. Here: three different people made six edits in fifteen minutes, which is well above what is normal for this page. No black box.

The page merges the same subject across languages into one story, and ranks by heat: more people and more languages rank higher, and quiet stories fade away.

It hides routine pages like seasons and lists by default. And it is honest about silence: if the detector stops, or no new edits arrive for ten minutes, the page warns you instead of just going quiet.

There is also a replay mode, which replays a recorded hour at sixty times speed. And that is exactly what Tanish is about to show you, live."

---

## TANISH: LIVE DEMO (1 min)

**Before you start (do this before the session begins, not on stage):**

1. `docker compose stop detector`
2. `./scripts/demo_replay.sh` and wait for `DEMO OK: 5 stories`
3. Open `http://localhost:8000/?run=demo` in the browser and leave it on that tab, in full screen.
4. If anything fails, use the screenshots in `~/Desktop/WikiPulse_demo_backup/`.

**On stage:**

| Time | Do                                                                                        | Say                                                                                                                                                                     |
| ---- | ----------------------------------------------------------------------------------------- | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| 0:00 | Switch to the browser (page already open). Point at the badge top right: "Replay · demo". | "This is our real system, replaying a recorded hour of Wikipedia edits at sixty times speed. Ten thousand real edits, run through the same Spark detector we run live." |
| 0:15 | Point at the top card: Michael Caine, 25 people.                                          | "Top story: Michael Caine, the actor. Twenty-five different people edited his page in fifteen minutes. That is the kind of burst that follows a big news item."         |
| 0:25 | Click the card. Point at the green "Why this alerted" box.                                | "Click a story and it explains itself: twenty-five people, thirty-three edits, about fifty-nine times a normal quarter-hour for this page."                             |
| 0:35 | Point at the bar chart.                                                                   | "And here is the rise, quarter-hour by quarter-hour. You can watch it build."                                                                                           |
| 0:42 | Point at the FR and ES cards next to it.                                                  | "The French and Spanish pages light up too. In the live system these merge into one story across languages. This demo skips that lookup so it runs without internet."   |
| 0:50 | Point at the list below (Senate election, Delimitation Bill).                             | "Below: other stories from the same hour, ranked by heat. Five stories, found automatically, no human picking them."                                                    |
| 0:57 | Switch back to slides.                                                                    | "Back to the slides: how it is built, and how well it works."                                                                                                           |

**If someone asks why Michael Caine appears three times:** "Those are three language versions. Live, they merge into one story; the demo skips the Wikidata lookup so it works offline."

**After the talk:** `docker compose start detector`.

---

## TANISH (slides 7, 8, 9)

### Slide 7: Architecture (1 min)

"Here is how it is built, left to right. A collector reads Wikipedia's stream, keeps only articles in four languages, hashes the editors, and publishes to Kafka. Spark Structured Streaming scores each window against a learned baseline and writes alerts to Kafka and MongoDB. A small web app turns alerts into stories.

Underneath, a Parquet archive keeps every edit, so we can learn baselines and replay any day.

The bottom row is what I am most proud of: an evaluation lab, with replay, ground truth, metrics, a tuning sweep and a labeling tool. We built the way to measure it together with the system itself.

Over three hundred tests pass on fixtures with no internet. We converted five point three six million history rows, with zero invalid. And as a course exercise we ran the same conversion in MapReduce and in Spark: fifty-one seconds against fifty-two on one machine. No meaningful difference at this size."

### Slide 8: Results (1 min)

"Now the results. We tested two ways: a fifteen-day backtest on history, and a live week.

In the backtest, WikiPulse caught five percent of the detectable portal articles, twenty-six of five hundred and eighteen. A simple edit-count rule, set to the same alert volume, caught one point five percent. So at the same volume, we find over three times more.

With the revert filter on, which is what runs live now, we catch twenty-three of five hundred and eighteen. The edit-counter at the same volume catches one. That is twenty-three against one.

Median delay is about ten minutes. The honest summary on the slide title: ahead of a plain edit counter, with recall as the open problem. The next slide and a later one explain why."

### Slide 9: Revert filter and precision (1 min)

"Precision, which means how many alerts are real. We measured it by hand-labeling.

On the first hundred alerts, labeled by two people, eighteen point six percent of the judged alerts were real. Many alerts were edit wars and vandalism cleanup: people undoing each other, which looks like a burst but is not news.

So we built a revert filter. It cut alert volume by sixty-eight percent, from one hundred thirty-three topics a day to forty-two, at the same recall.

Then we measured it directly on live alerts: sixteen percent, five of thirty-one. An earlier estimate had suggested sixty to seventy percent. The direct measurement did not support it, so we corrected it everywhere, in the report, numbers and slides.

We would rather give you a number we can defend. Over to Gavin."

---

## GAVIN (slides 10, 11, 12)

### Slide 10: Extensibility (1 min)

"Thanks, Tanish. One design idea I want to highlight: any text stream can plug in by producing one standard event, the TextEvent.

It has nine required fields: ID, source, times, language, topic, hashed user, bot flag and action. Everything downstream depends only on that shape: the Kafka keys, the windows, the archive layout, the alert IDs.

The table shows how Bluesky would fit. A post's topic would be a hashtag, the language comes from the post, and the user is a hash of the account ID. Nothing downstream changes.

To be clear, there is no Bluesky collector in our repository. It is a design exercise. But the contract is real and tested, and it is why adding a second source is one new collector, not a rewrite. It is also how we would test whether combining sources improves recall."

### Slide 11: What we learned (1 min)

"What did we learn? The main insight explains our recall.

Only about seven and a half percent of Current Events portal articles ever get a burst of three or more edits in fifteen minutes. Most notable events simply do not create an editing burst. So any burst detector, ours or anyone's, has a ceiling near that number. We measured the ceiling instead of guessing it.

Other findings: English alerted first on all three topics that appeared in several languages. And the United States leads the topics where we could resolve a country, at thirty-five percent.

The limits, stated plainly: six live days plus a fifteen-day backtest, recall measured on English only, and a curated portal that undercounts real events. That is what an honest evaluation looks like."

### Slide 12: Next steps and close (1 min)

"Where would we go next, in order of expected impact.

One: fix the target, with a second source of ground truth and a larger labeled sample under a clearer rubric. Two: make the revert filter the default everywhere and re-tune the thresholds over a longer period. Three: richer features, like edit size, edit-summary keywords, and cross-language co-alerts. Four: add a second stream, Bluesky, through the same TextEvent contract.

To sum up. We built a complete, tested big-data pipeline: a live stream, a batch history path, one detection engine for both, and a dashboard. We tested it carefully, and the result is clear: Wikipedia editing bursts do carry a real signal, better than a plain edit counter, but they catch only a small share of notable events.

That is WikiPulse. Thank you. We are happy to take questions."

---

## If they ask (short answers for anyone)

- **"Why is precision low?"** "Because many bursts are edit wars or maintenance, not news. The revert filter cuts the volume by two thirds. We measured it and report the number as it is: sixteen percent, with a wide range because the sample is small."
- **"Why is recall low?"** "Only about seven and a half percent of portal articles ever get three edits in fifteen minutes. That is a ceiling for any burst detector. We still beat an edit-counter at the same volume."
- **"Is this a product?"** "No, it is a course project. The market slide only explains why the question matters. We have not tested it with users."
- **"Is it live?"** "Yes. It has run on this laptop for days, collecting about two edits a second. The archive has no gaps longer than fourteen seconds in English."
- **"Does the demo use the real code?"** "Yes. Same Spark job, fed a recorded hour at sixty times speed."
- **"Is the history conversion done?"** "Yes. Five point three six million rows, validated with zero invalid, in both Spark and MapReduce."
- **"What about privacy?"** "Editor names are hashed with a salt at ingestion. We never store the raw name in the event."
