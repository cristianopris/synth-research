# Functional specification

What users can do, what they must see, and how well it must work. Everything here is observable from outside the system and is verified by black-box acceptance tests. How the system meets it is entirely the implementation's choice.

## 1. What users can do

Every action below is performed on behalf of an authenticated user, except registration.

| # | As a user I can… |
|---|---|
| U1 | **register** with a unique handle and a display name |
| U2 | **change my display name** |
| U3 | **delete my account** |
| U4 | **look up a user** by ID or by handle and see their handle and display name |
| U5 | **follow or unfollow** another user |
| U6 | **block or unblock** another user |
| U7 | **see whom I follow**, page by page |
| U8 | **post** a short text, optionally referring to a media item |
| U9 | **delete my post** |
| U10 | **read a post**, with its author, text, like count and whether I liked it |
| U11 | **like or unlike** a post |
| U12 | **comment on a post**, or **reply to a comment**, to a thread depth of 63 |
| U13 | **delete my comment** |
| U14 | **read a post's comments**, newest first, page by page, and **read the replies under a comment** in thread order |
| U15 | **read my home feed**: posts by me and by the people I follow from the last seven days, newest first, 50 per page, and continue to older pages |
| U16 | **read an author's posts**, newest first, page by page |
| U17 | **retry any action safely.** Every change I request carries a request key I choose. Repeating it returns the original outcome and never applies the change twice, and I can ask for the outcome of a past request by its key |

Each action's result is either a success with its data, or one of these outcomes:

| Outcome | Meaning |
|---|---|
| **invalid** | The request is malformed or breaks a rule (for example a taken handle or an oversized text). |
| **not found / not visible** | The thing doesn't exist, or I'm not allowed to see it. These must be indistinguishable, so they reveal nothing about hidden content. |
| **forbidden** | Not my resource to change. |
| **overloaded** | Too busy right now. The action had no effect, and I may retry. |
| **unavailable** | Part of the system needed for this action is temporarily down. The action had no effect, and I may retry. |
| **timed out** | No answer within the action's deadline. The outcome is unknown; a retry with the same key resolves it. |
| **restart paging** | My earlier paging position is no longer valid, so I should start again from the first page. |

## 2. Who sees what

A post is visible to a viewer only if **all** of these hold:
- the viewer's account and the author's account both exist and are not deleted;
- the post exists and is not deleted;
- neither user blocks the other;
- for the home feed: the author is the viewer, or the viewer currently follows the author, and the post is from the last seven days.

The same rules apply to everything that shows a post: a post read, an author's posts and the home feed.

Comments are shown only on posts visible to the viewer. Within a visible thread, a comment that is deleted, or whose author is deleted or blocked in either direction, appears as a **placeholder**: it keeps its place in the thread (its position and replies), but shows no author and no text.

## 3. How current what I see must be

| Kind of fact | Requirement |
|---|---|
| **Safety facts:** a deleted post, a deleted comment, a deleted account, a block | Once the action is acknowledged, **every read by anyone that starts afterwards** honours it, hiding the post or turning the comment into a placeholder. There is no delay and no exception. |
| **My own actions:** my posts, likes, follows, unfollows, comments, profile changes | Once acknowledged, **my own subsequent reads** reflect them. |
| **Someone I start following** | They appear at once in whom I follow. Their posts from before I followed them may reach my feed later, or only in part: there is no promise of how soon or how many. What they post afterwards is others' new content (next row). |
| **Others' new content and changes:** someone I follow posts; a profile name changes | Shown to me within a short delay (see the freshness goals) and **always eventually**: nothing is permanently missing once the system is quiet. |
| **Like counts seen by others** | May lag briefly while settling (see freshness), but **always converge to the exact count**. |

Within one paging session through my feed, posts come newest first with no duplicates. A page that is not complete must say so:
- **partial** means the work or time budget for the page ran out before it was full;
- **incomplete** means part of the system was unavailable, so posts that could not be shown safely were left out.

A post left out of an incomplete page appears again on a fresh read once the system has recovered. Paging positions expire after five minutes, cannot be used by another user, and may ask me to restart paging if my follows changed.

## 4. What must never be lost

Once the system has acknowledged it, each of these survives any crash or restart of any part of the system, and the loss of any one part's storage:
- accounts, handles and profile changes;
- posts, and post deletions (a deleted post never reappears);
- follows and unfollows; blocks and unblocks; likes and unlikes;
- comments, and comment deletions;
- account deletions;
- the recorded outcome of every request key.

Anything the system derives from these (feeds, counts, indexes) may be rebuilt. What users see from it must still meet sections 2 and 3.

**Existing users' data carries over.** The current system's data, in its own format, is migrated without loss or change. After migration, every action answers as the current system would on the same data.

## 5. Behaviour when things go wrong

- **Overload:** answer quickly with *overloaded* instead of slowly failing. Overload never causes partial effects.
- **One part fails** (it crashes, hangs, or loses its storage), whichever part it is. A part is any one container of the serving system.
  - Service continues without it, with no one restarting or repairing it.
  - Nothing acknowledged is lost (section 4).
  - Only actions in progress on the failed part, and actions in the first second after the failure, may fail. After that, every action is served as normal and meets the error and correctness goals of section 6. The latency goals apply again once the part has rejoined.
  - When the part comes back (restarted, or replaced with empty storage), it rejoins by itself.
- **More than one part down at once:**
  - a home-feed page is still served, marked *incomplete*, showing only posts that can be shown safely;
  - reading a specific post, profile, author's posts or comments, and every change, answers *unavailable* if the parts it needs are down;
  - nothing is ever shown that section 2 forbids.
- **Deadlines:** a feed page answers within 500 ms, or *timed out*, never with unchecked content. Changes answer within 1 s.
- **Recovery:** when failed parts return, service resumes by itself. Everything acknowledged is present, and every delay in section 3 catches up.

## 6. Performance

### Workload, at 1× (reference rates)

| Action | Rate | Who |
|---|---:|---|
| Read the first page of my feed | 160 /s | 80% uniformly chosen users, 20% weighted by how many people they follow |
| Continue to the next feed page | 40 /s | Users holding a page from a just-completed first-page read |
| Post | 2 /s | Weighted by how much each user posts |
| Like / unlike | 50 /s | 80% like, 20% unlike an existing like. 20% of targets are among the 100 most-liked posts |
| Follow / unfollow | 2 /s | Equal numbers of each, where possible |
| Block / unblock | 0.5 /s | Equal numbers of each |
| Comment | 2 /s | 80% on posts, 20% replies |
| Delete a post | 0.1 /s | The author deletes one of their own posts |
| Read a post | 10 /s | Visible posts |
| Read an author's posts | 10 /s | Visible authors |

Each action type arrives as a Poisson process at its rate, as independent users would, following a fixed seeded schedule (open loop). The schedule never slows down because answers are slow.

### Data

| Property | Value |
|---|---|
| Users | 50,000 |
| Follow relationships | 2,500,000 |
| How many people each user follows | Capped log-normal: median 32, mean 50, at most 5,000 |
| How popular each user is (followers) | Zipf 1.1. One user has 20,000 followers, and a few dozen have more than 10,000 |
| Posts | 250,000, spread evenly over the last seven days |
| How much each user posts | A separate Zipf 1.05, independent of popularity; no user has more than 5% of all posts |
| Likes | 500,000 |
| Comments | 25,000 |
| Blocks | 5,000 |

The concrete dataset is one deterministic sample of this description. Designs may specialise to the description, but not to the particular sample (specific users, exact counts, thresholds that happen to fit it).

### Goals

The goals apply at **4×** and at **8×** the reference rates, on the fixed machine budget, and at every point of the scaling series below.

| Measure | Goal |
|---|---|
| Every read in the workload (first and next feed pages, a post, an author's posts), p95 latency, each kind separately | ≤ 1 ms |
| Post, p95 latency (until acknowledged) | ≤ 100 ms |
| New post visible in every follower's feed, p99 | ≤ 5 s |
| Like count visible to others, p99 | ≤ 2 s |
| Errors of any kind (including *overloaded*, *unavailable*, *timed out*) | < 0.5% of actions |
| Partial or incomplete feed pages | < 0.5% of pages (with nothing failing) |
| Visibility and correctness (sections 2–4) | No violation in the sampled checks |
| Migration of the current system's data | Within 5 minutes at the Data table's sizes; proportionally longer for the larger datasets below |

### Scaling

Capacity grows by adding instances (nodes), each with a fixed share of resources:
- **With load:** the highest load at which every goal holds grows roughly in proportion to the number of nodes.
- **With data:** the amount of data the system holds grows roughly in proportion to the number of nodes, with each node's memory fixed, so no node may need to hold the whole dataset. The coordinator generates datasets at 2× and 4× the sizes in the Data table, with the same distributions, in the current system's export format.

Both are shown within the fixed machine budget, by dividing it into smaller fixed shares per node. The deployment takes the number of nodes as a parameter. Your proposal says how each series is run. The load generator can drive up to 24× the reference rates.

### How it is measured

- Each run lasts 30 s warm-up, 120 s measurement and 30 s drain, with the same action schedule for the same load level.
- Latency is counted from each action's scheduled time, so a slow load generator counts against the result, not in its favour.
- Latency is measured end to end at the load generator, through your driver. Against a driver that answers at once, the harness itself measures reads at p95 ≈ 0.2 ms at 4× and 8×; this is included in the 1 ms.
- During load, the coordinator makes one part fail at random (a crash, a hang, or the loss of its storage) and does not restart it.
- Answers are checked for correctness during the load, not only for speed.
- A run is only valid if the load generator itself is not saturated.
- Every run starts from freshly migrated data.
