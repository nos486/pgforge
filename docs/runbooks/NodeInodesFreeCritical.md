# NodeInodesFreeCritical

> A filesystem has almost no inodes left.

**Severity:** critical · **Fires when:** under 5% of the inodes are free for 5m · **Plan:** §11.11

## What it means

The same as [NodeInodesFree](NodeInodesFree.md), close to the end.

## Impact

Writes fail once they are used up.

## Diagnose

1. Follow [NodeInodesFree](NodeInodesFree.md).

## Fix

1. Free inodes now, or switch over to another node before this one stops.

## Prevent

- Act on the 15% warning.
