# Week 4 — Data Engineering Pipeline Hesabatı

**Tələbə ID:** 2026201119  
**DAG adı:** week4_2026201119  
**Məlumatların emal dövrü:** 01.11.2026 – 07.11.2026  
**Şəhər:** Şəki

## 1. Layihə haqqında

Bu layihənin məqsədi REST API vasitəsilə sensor məlumatlarını əldə etmək, emal etmək, saxlamaq və Apache Airflow vasitəsilə avtomatlaşdırılmış məlumat pipeline-ı qurmaqdır.

Pipeline üç əsas mərhələdən ibarətdir:

1. **Extract:** API-dən məlumatların əldə edilməsi və Bronze qatında JSON formatında saxlanılması.
2. **Transform:** Məlumatların təmizlənməsi, tiplərinin yoxlanılması və Parquet formatında Silver və Gold qatlarına yazılması.
3. **Load:** Gold qatındakı nəticələrin SQLite verilənlər bazasına yüklənməsi.

## 2. API-dən məlumatların əldə edilməsi

Pipeline 7 günlük məlumatları uğurla emal etmişdir.

| Göstərici | Nəticə |
|---|---:|
| Uğurlu səhifə cavabları | 56 |
| HTTP 429 xətaları | 4 |
| HTTP 503 xətaları | 10 |
| Təkrar sorğu hadisələri (Retry) | 14 |
| Ümumi HTTP sorğuları | 70 |
| Ən uzun gözləmə müddəti | 2,49 saniyə |
| Əldə edilmiş səhifələrin sayı | 56 |
| Hər gün üzrə qeyd sayı | 144 |
| Ümumi qeyd sayı | 1 008 |

Ümumi HTTP sorğularının sayı 56 uğurlu cavab və 14 təkrar sorğu hadisəsinin cəmi əsasında hesablanmışdır.

### Günlər üzrə nəticələr

| Tarix | Səhifə sayı | Retry sayı |
|---|---:|---:|
| 01.11.2026 | 8 | 0 |
| 02.11.2026 | 8 | 2 |
| 03.11.2026 | 8 | 3 |
| 04.11.2026 | 8 | 3 |
| 05.11.2026 | 8 | 4 |
| 06.11.2026 | 8 | 2 |
| 07.11.2026 | 8 | 0 |
| **Cəmi** | **56** | **14** |

API sorğuları zamanı HTTP 429 və HTTP 503 xətaları üçün təkrar sorğu mexanizmi tətbiq edilmişdir. Gözləmə müddəti eksponensial artım (Exponential Backoff) və təsadüfi gecikmə (Jitter) prinsipləri ilə hesablanmış, mövcud olduqda Retry-After başlığı nəzərə alınmışdır.

## 3. Məlumatların emalı

Xam məlumatlar Bronze qatında JSON faylları şəklində saxlanılmışdır.

Silver qatında məlumatlar yoxlanılmış, uyğun məlumat tiplərinə çevrilmiş və Parquet formatında saxlanılmışdır.

Silver qatının əsas sütunları:

- sensor
- city
- ts
- temp_c
- pm25

Gold qatında məlumatlar sensor və gün üzrə qruplaşdırılaraq aşağıdakı göstəricilər hesablanmışdır:

- `avg_temp_c` — orta temperatur;
- `max_pm25` — maksimum PM2.5 göstəricisi;
- `hours_pm25_over_35` — PM2.5 göstəricisinin 35-dən yüksək olduğu saatların sayı.

### Gold qatının nəticələri

- Ümumi sətir sayı: 42
- Sensor sayı: 6
- Emal edilmiş günlərin sayı: 7

PM2.5 göstəricisinin 35 həddini aşdığı ən yüksək müddət 9 saat olmuşdur. Bu nəticə üç fərqli sensor-gün kombinasiyasında qeydə alınmışdır.

| Sensor | Tarix | Həddi aşma saatı | Maksimum PM2.5 |
|---|---|---:|---:|
| S32-2 | 01.11.2026 | 9 | 51.8 |
| S32-6 | 03.11.2026 | 9 | 57.0 |
| S32-4 | 05.11.2026 | 9 | 52.1 |

## 4. Məlumatların təkrar yüklənmədən qorunması (Idempotency)

Gold qatındakı nəticələr SQLite verilənlər bazasına yüklənmişdir.

Cədvəldə `(sensor, day)` sütunlarından ibarət kompozit Primary Key istifadə edilmişdir.

Eyni məlumatların təkrar yüklənməsi zamanı dublikatların yaranmaması üçün `ON CONFLICT DO UPDATE` mexanizmi tətbiq edilmişdir.

İdempotency aşağıdakı şəkildə yoxlanılmışdır:

| Test | Əvvəlki qeyd sayı | Sonrakı qeyd sayı |
|---|---:|---:|
| İlk yükləmə | 0 | 6 |
| Təkrar yükləmə | 6 | 6 |

İkinci yükləmədən sonra qeyd sayı dəyişməmişdir. Bu, təkrar icra zamanı dublikatların yaranmadığını təsdiqləyir.

## 5. Apache Airflow ilə avtomatlaşdırma

Pipeline-ın idarə olunması üçün Apache Airflow 3.4.1 istifadə edilmişdir.

**DAG adı:** `week4_2026201119`

Tapşırıqların ardıcıllığı:

`extract_task → transform_task → load_task`

DAG 01.11.2026–07.11.2026 tarixləri üzrə backfill vasitəsilə icra edilmişdir.

Nəticələr:

- 7 DAG icrası uğurla tamamlanmışdır.
- 21 tapşırıq icrası uğurla tamamlanmışdır.
- Uğursuz tapşırıq sayı: 0.

## 6. Nəticə

Layihə çərçivəsində API-dən məlumatların əldə edilməsi, səhifələmə (Pagination), xətaların idarə olunması (Retry), Bronze/Silver/Gold arxitekturası, Parquet formatında məlumatların saxlanılması, SQLite verilənlər bazasına yüklənməsi və Airflow ilə avtomatlaşdırılması həyata keçirilmişdir.

Təqdim olunan 7 günlük emal dövründə bütün DAG icraları uğurla tamamlanmışdır.
