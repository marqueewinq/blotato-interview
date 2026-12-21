Contact info: marqueewinq@gmail.com

---

Cheapest solution: ManyChat or similar does all this without code.

---

If we still want backend for some reason, this design starts at constraints imposed by Instagram:

1. Normally account can't message person who never messaged it. The comment creates exception, but one DM only
2. After that one DM, account is locked out again until person answers; their answer unlocks free messaging for 24 hours
3. Throughput cap: 750 private-reply calls per hour (needs backlog queue)
4. Meta recommends webhooks (instead of polling) to learn about the events

So, these mostly design the system for us already:

```
Instagram webhook (theirs) -> Webhook receiver -> Queue -> Workers
Webhook receiver: 
  - verifies signature
  - immediately returns 200
  - store raw event
  - posts into Queue
Queue:
  - Deduplication (idempotency key = `comment_id` or message id)
  - Rate limiting (because of constraint#3)
  - Other broker-worker pattern stuff (retries, at-least-once delivery etc.)
Worker:
  - runs conversation state machine
  - stores state (conversation node, emails, tokens) somewhere else (like shared Postgres/Redis etc.)
  - calls Meta API (comment replies and DMs)
```

We also need some kind of `Scheduler` pod/job to refresh tokens before expiry and expire conversations stuck in `awaiting_email`.

Worker's state machine is simple:

1. `comment_received`: text matches `pricing` (case-insensitive, word boundary), author not own account
2. `dm_sent`: `POST /{ig_id}/messages` with `recipient: {comment_id}`
    on failure -> `failed` and skip public reply
3. `awaiting_email`: `POST /{comment_id}/replies` "Sent you a DM!"
4. `email_received`: `messages` webhook from same igsid; extract and validate email
    invalid -> re-prompt, 24h window is open now
5. `link_sent`: `POST /{ig_id}/messages` with `recipient: {id: igsid}`

Terminal states: `link_sent` and `failed`; also `expired` (set by `Scheduler`)

Meta's and our quirks:

- Own "Sent you a DM!" reply fires `comments` webhook too ( need filtering by author ID)
- Send private reply first, then public reply (DM can still fail because of user's privacy settings)
- If same user comments on 5 posts -- one open conversation per igsid, skip duplicate prompt.
- Storing emails: disclose purpose in DM, support Meta data-deletion callback.

---
