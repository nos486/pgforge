# PGForge

سکوی استقرار و مدیریت **آفلاین** PostgreSQL HA:
Patroni + etcd + HAProxy + keepalived + PgBouncer + pgBackRest + TimescaleDB + PostGIS.

این مخزن پیاده‌سازی «طرح جامع معماری و عملیات PGForge (نسخه ۲.۱)» است و فاز به فاز طبق نقشهٔ راه بخش ۱۶ جلو می‌رود.
وضعیت هر فاز در [docs/ROADMAP.md](docs/ROADMAP.md) است.

## وضعیت فعلی: فاز ۰ (پایه)

| جزء | مسیر | بخش طرح |
| --- | --- | --- |
| ماتریس سازگاری نسخه‌ها و سیستم‌عامل‌ها | `compat.yaml`, `internal/compat` | ۱ب |
| مدل desired state کلاستر و قواعد سخت توپولوژی | `internal/spec`, `examples/` | ۳.۱، ۸ |
| تیونینگ بر اساس RAM، برآورد حافظه و قواعد workerها | `internal/tune` | ۷.۲، ۸ب.۳، ۱۰ |
| موتور رندر کانفیگ‌ها (patroni.yml، haproxy.cfg، keepalived، pgbouncer، etcd، pgBackRest، nftables، compose) | `internal/render` | ۴، ۶.۴، ۹ |
| CA داخلی برای mTLS | `internal/ca` | ۱۴ |
| کاتالوگ پارامترها از `pg_settings` + اعتبارسنجی نوع/بازه/واحد | `internal/catalog`, `catalog/` | ۸ب.۲، ۸ب.۳ |
| ایمیج‌ها (postgres، etcd، haproxy، keepalived، pgbouncer، کنترلر، agent) | `images/`, `Dockerfile` | ۱ب.۳، ۷ |
| باندل آفلاین امضاشده (ed25519 + tar.zst) | `internal/bundle` | ۱۳ |
| کنترلر: API، SQLite (WAL)، نسخه‌بندی تغییرناپذیر، قفل خوش‌بینانه، audit زنجیره‌ای، secret رمزشده | `internal/controller`, `internal/store` | ۸ب.۶، ۸ب.۸، ۱۴ |
| agent: API تایپ‌شده با mTLS، نوشتن اتمیک فایل‌ها زیر `/app` با تاریخچه | `internal/agent`, `cmd/pgforge-agent` | ۱ب.۳، ۱۴ |
| نصب کنترلر | `deploy/install.sh`, `deploy/controller/` | ۱ب.۳ |

## شروع سریع

```sh
make build                                   # bin/pgforge, bin/pgforge-agent
bin/pgforge validate -f examples/standard.yaml
bin/pgforge render   -f examples/standard.yaml -o rendered   # همهٔ فایل‌های /app هر سرور
bin/pgforge tune -ram-mb 65536
bin/pgforge compat check -os rhel -os-version 9.4

# کنترلر (پنل روی https://localhost:8443، توکن مدیر یک‌بار چاپ می‌شود)
bin/pgforge serve -listen :8443 -data ./data -compat compat.yaml -catalog catalog

# ایمیج‌ها، کاتالوگ و باندل (روی ماشین اینترنت‌دار)
make images catalog
bin/pgforge bundle keygen -out pgforge-signing
make bundle
bin/pgforge bundle verify -pub pgforge-signing.pub pgforge-bundle-*.tar.zst
```

## API کنترلر (فاز ۰)

همهٔ مسیرهای `/api/` توکن `Authorization: Bearer <admin token>` می‌خواهند.

| مسیر | کار |
| --- | --- |
| `POST /api/v1/validate` | بررسی spec (YAML/JSON): قواعد توپولوژی، پارامترها، نوار حافظه |
| `PUT /api/v1/clusters/{name}` | ثبت نسخهٔ جدید desired state؛ `If-Match: <نسخهٔ مبنا>` و `X-PGForge-Reason` اجباری |
| `GET /api/v1/clusters/{name}/plan` | Plan: فایل‌های رندرشدهٔ هر نود (hash، مالک، مجوز، secretهای لازم) + بدنهٔ `PATCH /config` |
| `GET /api/v1/clusters/{name}/history` | تاریخچهٔ نسخه‌ها |
| `GET /api/v1/catalog/{major}` و `POST .../check` | کاتالوگ پارامترها و اعتبارسنجی یک مقدار |
| `GET /api/v1/tune?ram_mb=N` | پیشنهاد تیونینگ |
| `GET /api/v1/audit` | audit log با بررسی زنجیرهٔ hash |

## توسعه

```sh
make lint test
```

CI روی هر PR: تست‌های Go، رندر کلاستر نمونه و بررسی خروجی با ابزار واقعی (`nft -c`، `docker compose config`، `patroni --validate-config`، `haproxy -c`)، ساخت ایمیج postgres، smoke test اکستنشن‌ها و تولید کاتالوگ پارامترها.
