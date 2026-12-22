Contact info: marqueewinq@gmail.com

---

Cheapest solution: ManyChat or similar does all this without code.

---

If we still want backend for some reason, this design starts at constraints imposed by Instagram:

1. Normally account can't message person who never messaged it. The comment creates exception, but one DM only
2. After that one DM, account is locked out again until person answers; their answer unlocks free messaging for 24 hours
3. Throughput cap: 750 private-reply calls per hour per account (needs backlog queue)
4. Meta recommends webhooks (instead of polling) to learn about the events
5. Private reply must be sent within 7 days of the comment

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

`comment_received` and `email_received` are steps inside a handler, not stored; `conversations.status` holds only `dm_sent | awaiting_email | link_sent | failed | expired`.

Meta's and our quirks:

- Own "Sent you a DM!" reply fires `comments` webhook too ( need filtering by author ID)
- Send private reply first, then public reply (DM can still fail because of user's privacy settings)
- If same user comments on 5 posts -- one open conversation per igsid, skip duplicate prompt.
- Storing emails: disclose purpose in DM, support Meta data-deletion callback.

---

## Implementation sketch

I assume this is not supposed to be fully coded, so i reuse the things you stated in the task description.

Design points:

1. Postgres covers queue, dedup and concurrency through constraints (to keep less code)
   
    Why? No need to introduce other systems and additional logic we need to support
  
4. Handlers run in Worker, fed from a Postgres `jobs` table (`FOR UPDATE SKIP LOCKED`, 5-min lease, delete after handler)
    
    Rate limit (750 private replies/hour) is an hourly counter per account (`insert ... on conflict do update ... where n < 750`); only `comment` jobs take a slot
    Over the limit -> job pushed to next hour
    Meta rate-limit error -> job retried in 15 min (Meta's count may differ from ours; also absorbs fixed-window burst at hour boundary)
    7-day window leaves room for ~126K comments/account backlog (clean up in scheduler)

5. Automation is just a config row
    
    Why? No need to generalize now (later can introduce several tables/worker queues for different flows)

Postgres side:

```sql
create table automations (
  id           bigserial primary key,
  account_id   bigint not null,
  keyword      text not null,
  dm_prompt    text not null,
  public_reply text not null,
  dm_link      text not null,
  active       bool not null default true
);

create table conversations (
  id            bigserial primary key,
  account_id    bigint not null,
  automation_id bigint not null references automations,
  igsid         text not null,
  comment_id    text not null unique,
  status        text not null,  -- dm_sent | awaiting_email | link_sent | failed | expired
  email         text,
  updated_at    timestamptz not null default now()
);

-- at most one open conversation per (account, user)
create unique index one_open_per_user on conversations (account_id, igsid)
  where status in ('dm_sent', 'awaiting_email');

create table jobs (
  id         bigserial primary key,
  account_id bigint not null,
  kind       text not null,  -- comment | message
  payload    jsonb not null,
  run_at     timestamptz not null default now()
);

create table rate_windows (
  account_id bigint not null,
  hour       timestamptz not null,
  n          int not null,
  primary key (account_id, hour)
);
```

Handlers; i assume we already have:

 - parsed webhook events (`c`, `m`)
 - Meta interface (`send_private_reply`, `reply_to_comment`, `send_dm`, raising `RateLimited` / `SendError`)

```python
def match_automation(account_id, text):
    automations = db.all(
        "select * from automations where account_id = %s and active order by id",
        account_id,
    )
    for a in automations:
        if re.search(rf"\b{re.escape(a.keyword)}\b", text, re.I):
            return a
    return None


def on_comment(c):
    if c.author_id == c.account_ig_id:  # our own "Sent you a DM!" reply
        return
    a = match_automation(c.account_id, c.text)
    if a is None:
        return
    conv_id = db.scalar(
        """
        insert into conversations (account_id, automation_id, igsid, comment_id, status)
        values (%s, %s, %s, %s, 'dm_sent')
        on conflict do nothing
        returning id""",
        c.account_id,
        a.id,
        c.author_igsid,
        c.comment_id,
    )
    if conv_id is None:  # redelivered webhook, or user already has an open conversation
        return
    try:
        send_private_reply(c.comment_id, a.dm_prompt)
    except RateLimited:
        # DM not sent: drop the row to start clean next time
        db.exec("delete from conversations where id = %s", conv_id)
        raise
    except SendError:
        transition(conv_id, "dm_sent", "failed")
        return
    reply_to_comment(c.comment_id, a.public_reply)
    transition(conv_id, "dm_sent", "awaiting_email")


def on_message(m):
    if m.is_echo:  # our own outgoing DMs also arrive as message webhooks
        return
    with db.transaction():
        conv = db.one(
            """
            select c.id, a.dm_prompt, a.dm_link
            from conversations c join automations a on a.id = c.automation_id
            where c.account_id = %s and c.igsid = %s
              and c.status in ('dm_sent', 'awaiting_email')
            for update of c""",
            m.account_id,
            m.sender_igsid,
        )
        if conv is None:
            return
        email = extract_email_from_text(m.text)
        if email:
            db.exec(
                """update conversations
                       set status = 'link_sent', email = %s, updated_at = now()
                       where id = %s""",
                email,
                conv.id,
            )
    send_dm(m.sender_igsid, conv.dm_link if email else conv.dm_prompt)


def transition(conv_id, from_status, to_status):
    # Conditional: user may answer before the public reply lands; don't overwrite link_sent.
    db.exec(
        """update conversations set status = %s, updated_at = now()
               where id = %s and status = %s""",
        to_status,
        conv_id,
        from_status,
    )

```

`Scheduler`:

```sql
update conversations set status = 'expired', updated_at = now()
where status in ('dm_sent', 'awaiting_email')
  and updated_at < now() - interval '24 hours';

-- past Meta's 7-day private-reply window
delete from jobs where kind = 'comment' and (payload->>'created_at')::timestamptz < now() - interval '7 days';

delete from rate_windows where hour < now() - interval '1 day';
```

Reliability:

- Same comment processed twice (redelivery, parallel workers): `comment_id` unique stops the second run. Would be blocked by their API anyway, but no reason to send unnecessary requests
- Each handler first records new status, then makes API call to Insta; so on crash between write and send, we lose a DM (Meta does not have idempotence key for send)
- Jobs are at-least-once -- deleted only after its handler finishes. If the worker dies mid-job, the 5-minute lease expires and another worker runs it again. That's safe because each handler returns early on a repeat:
  - on_comment: the insert conflicts on comment_id -- returns
  - on_message: the conversation is already link_sent, no longer open -- returns
- If the user's reply had no valid email, a re-run asks for the email a second time -- i guess it's fine
- If we crash just after first insert, we only free it in Scheduler, after 24h -- can tune

---

I wrote most of this myself; asked AI to fill in the functions bodies, models definitions. Also AI reviewed the full thing.
