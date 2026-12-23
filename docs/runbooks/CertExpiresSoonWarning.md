# CertExpiresSoonWarning

> A certificate on a node expires within 30 days.

**Severity:** warning · **Fires when:** a certificate file under `/app/*/config/certs/` expires in less than 30 days · **Plan:** §11.16

## What it means

A certificate has less than a month left. Automatic renewal should have replaced it long ago (at
two thirds of its life, inside the maintenance window), so something keeps it from running: most
often the cluster has no maintenance window (Overview page, "Set window"). Two weeks before the
expiry the renewal stops waiting for a window. It is the early warning for
[CertExpiresSoon](CertExpiresSoon.md).

## Impact

None yet.

## Diagnose and fix

Look at the automatic renewal line in the panel's Certificates section for the reason, fix it, and
follow [CertExpiresSoon](CertExpiresSoon.md). There is time to renew one node at a time in a quiet hour.

If the file is the intermediate or root CA, plan a CA rotation with overlap: distribute a bundle
with both CAs, issue new leaves, then retire the old CA.
