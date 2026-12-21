# نقشهٔ راه پیاده‌سازی

مبنا: بخش ۱۶ طرح. هر فاز در یک یا چند PR پیاده می‌شود.

## فاز ۰ — پایه (این PR)

- [x] `compat.yaml` و اعتبارسنجی ماتریس (PG 18 + TimescaleDB 2.30 + PostGIS 3.6 + Patroni 4.1.6 روی RHEL 9 / 8.10 و Ubuntu 22.04/24.04، رد RHEL 8.0 تا 8.9)
- [x] pipeline ساخت ایمیج `pgforge/postgres` (Debian 13 + PGDG + Timescale + PostGIS + اکستنشن‌های بخش ۷.۳ + Patroni در venv + pgBackRest) و smoke test
- [x] تولید کاتالوگ پارامترها از `pg_settings` همان ایمیج (`pgforge catalog gen`) + فرادادهٔ فارسی
- [x] `bundle build/verify` با امضای ed25519
- [x] اسکلت کنترلر (API، SQLite، audit، secretها) و agent (mTLS)
- [x] CA داخلی
- [x] موتور قالب/رندر کانفیگ‌ها
- [ ] آزمون یکپارچگی روی کلاستر واقعی ۳ نودی (نیازمند VM؛ پیش از شروع فاز ۱)

## فاز ۱ — MVP

- [ ] ویزارد ۱۰ مرحله‌ای (UI ری‌اکت، RTL)
- [ ] Standards step و Prerequisites Doctor (بخش ۵، ۵ب، ۵ج) و ابزار `pgforge-check`
- [ ] bootstrap نودها با SSH، نصب agent، توزیع گواهی‌ها
- [ ] Apply: ترتیب استقرار etcd → Patroni/PG → PgBouncer → HAProxy/keepalived، فایروال با rollback ۶۰ ثانیه‌ای و گزارش exposure
- [ ] ویرایشگر پارامترها: `PATCH /config`، تأیید همگرایی نودها، pending_restart و rolling restart ساده، rollback
- [ ] داشبورد وضعیت، switchover/restart/reinit
- [ ] pgBackRest: stanza-create، زمان‌بندی روی agent، restore به نود جدید
- [ ] exporters + VictoriaMetrics + هشدارهای حیاتی

## فاز ۲ تا ۴

طبق جدول بخش ۱۶ طرح.

## تفاوت‌ها و تصمیم‌های اجرایی نسبت به متن طرح

| مورد | متن طرح | پیاده‌سازی | دلیل |
| --- | --- | --- | --- |
| ایمیج پایه | ۷.۱: `debian:12-slim`؛ ۱ب.۱: Debian 13 | Debian 13 (trixie) | ۱ب مبنای نسخهٔ اول است |
| agent | ۴.۱: باینری systemd؛ ۱ب.۳: کانتینر | کانتینر (`deploy/agent`) با `host network` و `pid: host` | ۱ب.۳ جدیدتر است؛ break-glass با SSH |
| پروتکل agent | gRPC با mTLS | HTTPS/JSON با mTLS (TLS 1.3، فقط CN کنترلر) | بدون وابستگی به protoc؛ قرارداد typed حفظ شده و بعداً قابل تعویض |
| nftables | `ip saddr { @set1, @set2 }` | یک قانون به‌ازای هر set | نحو طرح در `nft -c` خطا می‌دهد |
| Patroni tags | `nofailover` و `failover_priority` با هم | فقط `failover_priority` (۰ = nofailover) | Patroni 4.1 هر دو را با هم رد می‌کند |
| RO fallback | توضیحی در کامنت | frontend `pg_ro` + `use_backend pg_ro_primary if { nbsrv(pg_ro_replicas) eq 0 }` | پیاده‌سازی همان ایده |
| pgBackRest روی نود DB | فقط کلاینت | سرویس دوم `pgbackrest-server` در همان ایمیج | repo host از طریق TLS (پورت 8432) به نود دسترسی دارد |
| کلید اصلی secretها | unseal با passphrase/TPM | فایل `master.key` (0600) | unseal در فاز ۳ |
