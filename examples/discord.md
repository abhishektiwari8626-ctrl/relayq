# Send notifications to Discord

relayq delivers the exact JSON you send it, and Discord's webhooks show the text in the field
`content`. So this should need no code.

**Not tried with a real channel yet.** Every event of relayq also has a `type`, and Discord's
documentation does not say what it does with a field it does not know. If it refuses the
message, the reason is on the event's page in the dashboard.

1. In Discord, open the channel's settings, then Integrations, then Webhooks. Create one and
   copy its URL. **Treat the URL like a password:** whoever has it can post to the channel.

2. Register it. Set `RELAYQ` to the address of your relayq and `API_KEY` to its key:

   ```
   curl "$RELAYQ/v1/endpoints" -H "Authorization: Bearer $API_KEY" \
     --json '{"url": "https://discord.com/api/webhooks/..."}'
   ```

3. Send something:

   ```
   curl "$RELAYQ/v1/events" -H "Authorization: Bearer $API_KEY" \
     -H "Idempotency-Key: deploy-42" \
     --json '{"type": "deploy.finished", "content": "Version 42 is live"}'
   ```

   `content` holds up to 2,000 characters. If it contains text from users, add
   `"allowed_mentions": {"parse": []}`, so that nobody can ping the whole server.

If Discord is down or limits the rate (it answers 429 with `Retry-After`), relayq waits and
tries again. Sending the same request twice with the same key posts only once.

A message can still appear twice in one case: Discord received it, but the worker crashed
before it could record that. Discord does not look at `webhook-id`, so it cannot tell.

Every event goes to every enabled endpoint, so give Discord a relayq of its own if you also
deliver events that do not belong in the channel.
