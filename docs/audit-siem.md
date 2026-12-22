# Audit export to a SIEM

`pgforge serve` ships every audit entry, in chain order, to syslog and/or a JSON-lines file:

```sh
bin/pgforge serve ... \
  -audit-syslog tls://siem.example:6514 -audit-syslog-ca siem-ca.pem \
  [-audit-syslog-cert client.crt -audit-syslog-key client.key] [-audit-syslog-facility authpriv] \
  -audit-file /app/pgforge/log/audit.jsonl
```

- Syslog is RFC 5424 over TCP+TLS (`tls://`, RFC 5425), plain TCP (`tcp://`, octet counting) or UDP (`udp://`, RFC 5426; datagrams over 8 KiB have their detail cut and `truncated="1"`). MSGID is `audit`, severity notice; the structured data `[audit@32473 id actor action target hash prev chain]` carries the fields SIEM rules filter on, and the message is the entry as JSON.
- The JSON-lines file is appended and fsynced per batch, and reopened for every batch, so logrotate can move it away.
- The position of the last shipped entry (id and hash) is kept per destination in the controller database. A restart resumes from it; a new destination receives the whole log. Over TCP a batch only counts as shipped once the receiver's TCP stack acknowledged every byte and the connection is still open; otherwise it is sent again. Delivery is at least once: deduplicate on `id`.
- Every record carries `id`, `hash` and `prev_hash`, so the chain can be checked on the SIEM side. An entry that does not follow the previous one shipped is still sent, marked `chain="broken"`, and logged as an error.
- `/metrics` exposes `pgforge_audit_export_lag_entries`, `pgforge_audit_export_failures`, `pgforge_audit_export_last_shipped_timestamp_seconds` and `pgforge_audit_export_chain_broken_entry` per sink.
