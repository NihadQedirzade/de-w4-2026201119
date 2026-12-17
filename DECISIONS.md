# Texniki Qərarlar (DECISIONS)

**Layihə:** Week 4 — Data Engineering Pipeline  
**Tələbə ID:** 2026201119

Bu sənəddə layihənin hazırlanması zamanı qəbul edilmiş əsas texniki qərarlar, nəzərdən keçirilmiş alternativlər və seçim səbəbləri qeyd olunur.

## 1. API sorğularında Retry mexanizmi

**Qəbul edilmiş qərar:**

API sorğularında maksimum 5 təkrar cəhd nəzərdə tutulmuşdur. HTTP 429 və HTTP 503 cavabları zamanı sorğu yenidən göndərilir. Gözləmə müddəti Exponential Backoff və Jitter əsasında hesablanır. HTTP 429 cavabında Retry-After başlığı mövcud olduqda nəzərə alınır.

**Alternativlər:**
- Xəta baş verdikdə sorğunu təkrarlamadan dayandırmaq.
- Hər təkrar cəhd üçün sabit gözləmə müddətindən istifadə etmək.
- Bütün HTTP xətaları üçün eyni Retry mexanizmini tətbiq etmək.

**Seçim səbəbi:**

API müvəqqəti əlçatmaz olduqda məlumatların itirilməsinin qarşısını almaq və serverə ardıcıl sorğuların yaratdığı yükü azaltmaq üçün eksponensial gözləmə müddəti seçilmişdir.

## 2. Məlumatların saxlanılması üçün Bronze/Silver/Gold arxitekturası

**Qəbul edilmiş qərar:**

Məlumatlar üç ayrı qatda saxlanılır:

- Bronze — API-dən əldə edilmiş xam JSON məlumatları.
- Silver — yoxlanılmış və uyğun məlumat tiplərinə çevrilmiş Parquet məlumatları.
- Gold — sensor və gün üzrə hesablanmış yekun göstəricilər.

**Alternativlər:**
- Bütün məlumatları bir faylda saxlamaq.
- Xam və emal olunmuş məlumatları eyni qovluqda saxlamaq.
- Aralıq Silver qatından istifadə etmədən birbaşa yekun nəticələri hesablamaq.

**Seçim səbəbi:**

Üçqatlı arxitektura məlumatların mərhələlər üzrə idarə edilməsini, yoxlanılmasını və sonradan yenidən emalını asanlaşdırır.

## 3. Idempotency və məlumatların təkrar yüklənməsi

**Qəbul edilmiş qərar:**

Gold məlumatları SQLite verilənlər bazasında saxlanılır. `(sensor, day)` sütunları kompozit Primary Key kimi müəyyən edilmişdir. Təkrar yükləmə zamanı `ON CONFLICT DO UPDATE` mexanizmindən istifadə edilir.

**Alternativlər:**
- Hər icrada bütün cədvəli silib yenidən doldurmaq.
- Dublikatların yaranmasına icazə vermək.
- Təkrar yükləmə zamanı mövcud qeydləri nəzərə almamaq.

**Seçim səbəbi:**

UPSERT mexanizmi eyni sensor və gün üçün dublikatların yaranmasının qarşısını alır və pipeline-ın təhlükəsiz şəkildə təkrar icrasına imkan verir.

## 4. Məlumatların Parquet formatında saxlanılması

**Qəbul edilmiş qərar:**

Silver və Gold qatlarında məlumatların saxlanılması üçün Parquet formatı seçilmişdir.

**Alternativlər:**
- CSV formatı.
- JSON formatı.
- Məlumatların yalnız verilənlər bazasında saxlanılması.

**Seçim səbəbi:**

Parquet sütun əsaslı (columnar) formatdır və məlumat tiplərini qoruyur. Analitik sorğular və böyük həcmli məlumatların emalı üçün əlverişlidir.

## 5. Pipeline-ın Apache Airflow ilə idarə olunması

**Qəbul edilmiş qərar:**

Pipeline üç ayrı tapşırıqdan ibarət Airflow DAG vasitəsilə idarə edilir:

`extract_task → transform_task → load_task`

DAG gündəlik icra üçün konfiqurasiya edilmiş, catchup aktivləşdirilmiş və tapşırıqlar üçün Retry parametrləri müəyyən edilmişdir.

**Alternativlər:**
- Bütün mərhələləri bir Python skriptində ardıcıl icra etmək.
- Windows Task Scheduler istifadə etmək.
- Pipeline-ı əl ilə işə salmaq.

**Seçim səbəbi:**

Airflow tapşırıqlar arasında asılılıqları idarə etməyə, icraları izləməyə, xətaları görməyə və keçmiş tarixlər üçün Backfill həyata keçirməyə imkan verir.

---

## Yekun

Layihədə qəbul edilmiş texniki qərarlar məlumatların etibarlı əldə edilməsi, mərhələli emalı, təkrar yüklənmədən qorunması və avtomatlaşdırılmış idarə olunması məqsədi daşıyır.
