# AlertWatcherCannotSend

> A server that should report a dead controller reaches no alert receiver.

**Severity:** warning · **Fires when:** `pgforge_alert_watch_receiver_ok` is 0 for every receiver of the server, for 30m · **Plan:** §11.15

## What it means

Up to two servers of each cluster watch the controller and send [ControllerUnreachable](ControllerUnreachable.md)
themselves when the alerting stops. They look every hour whether they reach the webhook, the mail server
or the bot, without sending anything. This one reaches none of them.

## Impact

Nothing now: other alerts are sent by the controller. But if the controller dies, this server cannot
tell you.

## Diagnose

1. **Monitoring → Alert settings → Send a test alert** shows the reason per server.
2. On the server:
   ```sh
   docker logs --since 2h pgforge-agent 2>&1 | grep 'controller watch'
   ```

## Fix

1. Open the way from this server to the receiver in your firewall, or set a proxy that it may use.
2. A server without internet cannot reach Telegram: add a receiver inside your network, such as your own
   mail relay or a messenger with its own `api_url`.
3. A refused login or token: enter it again in the alert settings and save.

The check repeats every 5 minutes while no receiver answers, so the alert ends soon after the repair.

## Prevent

- Press **Send a test alert** after each change of the receivers or of the network.
