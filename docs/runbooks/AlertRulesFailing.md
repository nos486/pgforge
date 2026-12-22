# AlertRulesFailing

> Part of the alert rules does not work.

**Severity:** warning · **Fires when:** vmalert reports errors while evaluating rules for 10m · **Plan:** §11.15

## What it means

VictoriaMetrics is overloaded or down, or a rule is wrong after an update.

## Impact

The affected alerts would not fire.

## Diagnose

1. On the controller:
   ```sh
   docker logs --since 30m vmalert | grep -i error | tail
   curl -s 127.0.0.1:8880/api/v1/rules | grep -o '"lastError":"[^"]\+"' | sort -u
   ```

## Fix

1. Restart VictoriaMetrics if it does not answer; check its disk space first.
2. A wrong rule: report it as a bug, with the message.

## Prevent

- Keep a tenth of the controller's disk free.
