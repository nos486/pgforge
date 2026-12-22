# TableConversionUnfinished

> A table conversion was started and nobody finishes it.

**Severity:** warning · **Fires when:** a conversion to or from a hypertable is open and no step of it has run for about 40 minutes · **Plan:** §11.20

## What it means

The conversion was stopped, or it ended with an error. The table works as before, but a trigger
still writes every change to a log, so that the conversion can continue.

## Impact

- The log grows with every change to the table, and the half-made copy keeps its space.
- Writes to the table are somewhat slower.

## Diagnose

1. Panel, **Database browser**: the table is marked **converting**.
2. **Jobs and versions**: the last `table.convert` job says why it stopped, for example too little
   free space or a replica that is too far behind.
3. The metric `pgforge_convert_log_bytes` is the size of the log.

## Fix

1. Remove the cause. Then open the table's menu in the Database browser, choose the conversion
   again and choose **Continue**. It goes on where it stopped.
2. If you do not need the conversion, choose **Cancel it and delete the partial copy** there. The copy and the log are removed and
   the table stays as it is.

## Prevent

- Start a large conversion when every server has room for a second, uncompressed copy of the table.
