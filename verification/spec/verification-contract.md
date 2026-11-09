# Verification contract



The checker models what the spec lets a user see. It builds each fact from the export plus every recorded change. Each change carries its interval from request to answer and its outcome:
- applied;
- not applied;
- unknown, until a later lookup by key settles it.

| Fact | During load | After the drain (quiet reads) |
|---|---|---|
| Deleted post, deleted comment, deleted account, a block | Hidden from every read that starts after the acknowledgement | same |
| The viewer's own changes: posts, likes, follows, unfollows, renames, unblocks | Visible to the viewer's reads that start after the acknowledgement. A follow must show at once in whom they follow. | same |
| A newly followed author's posts from before the follow | Optional: may arrive late or in part (spec section 3) | Optional |
| Others' new posts, renames and unblocks; like counts | Any state the fact has had may still show. The delay is measured by the probes, not judged. | Exact |
| Content (text, media, time, author), order, duplicates, the seven-day window, the follow relation | Exact | Exact |
| A feed page's completeness in the range it covers | Required unless the page is marked partial or incomplete | Required |

Every read in the history is checked. Results are reported per stratum, with a rule-of-three upper bound: zero violations in n checks means a rate below 3/n at 95%. The strata are:
- by viewer: followers of 10k+ authors, viewers with 1,000+ followees, viewers with blocks;
- by recent activity: a recent own follow change, a recent block change, a recent post deletion;
- by read: hot posts, continuation pages, degraded pages;
- by source: trace, probe, canary, quiet.



The functional/user-action contracts are versioned with each experiment iteration.
