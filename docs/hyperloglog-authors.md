# عدّ المؤلفين بـ HyperLogLog (`HyperLogLogAuthors.scala`)

## نظرة عامة

الهدف: نعرف **كم مؤلفًا مختلفًا** يوجد في dataset الأوراق (arXiv) بطريقتين، ونقارن بينهما:

1. **العدّ الدقيق** بـ `countDistinct`: يعطي الرقم الصحيح، لكنه يحتاج shuffle كبيرًا.
2. **التقدير** بـ `approx_count_distinct` (خوارزمية HyperLogLog++): يعطي رقمًا قريبًا من الصحيح بسرعة أكبر وذاكرة أقل. نجرّبه بدقتين: `rsd = 0.05` و `rsd = 0.02`.

الناتج ثلاثة صفوف (صف لكل طريقة) فيها العدد ونسبة الخطأ والوقت.

```
data/clean_data (authors_list) -> explode -> تنظيف الأسماء -> cache
    -> countDistinct              (exact)
    -> approx_count_distinct 0.05 (estimate)
    -> approx_count_distinct 0.02 (estimate)
    -> 3 rows -> Parquet
```

- الملف: `src/main/scala/HyperLogLogAuthors.scala` (على branch `fathi/task-01-hyperloglog`)
- الـ input الافتراضي: `data/clean_data`
- الـ output الافتراضي: `data/results/hll_vs_exact`

## مثال صغير

هذا هو الـ fixture الذي استعملناه في الفحص. كل سطر هو قيمة `authors_list` لورقة واحدة:

| ورقة | `authors_list` |
|---|---|
| 1 | `["John Smith", "  john   smith ", "JOHN SMITH", "Jane<TAB>Doe"]` |
| 2 | `["jane doe", null, "", "   ", "<NBSP>Ali<NBSP> Hassan "]` |
| 3 | `null` |
| 4 | `[]` |
| 5 | `["Ali Hassan", "Bob"]` |

(`<TAB>` حرف tab، و `<NBSP>` مسافة Unicode من نوع non-breaking space.)

**بعد `explode`:** كل اسم يصبح صفًّا لوحده. الورقة 3 (`null`) والورقة 4 (`[]`) لا تعطيان أي صف.

**بعد التنظيف (`normalizedAuthorNames`):**

| قبل | بعد |
|---|---|
| `John Smith` / `  john   smith ` / `JOHN SMITH` | `john smith` (3 صفوف) |
| `Jane<TAB>Doe` / `jane doe` | `jane doe` (صفّان) |
| `<NBSP>Ali<NBSP> Hassan ` / `Ali Hassan` | `ali hassan` (صفّان) |
| `Bob` | `bob` |
| `null` / `""` / `"   "` | تُحذف |

النتيجة **8 صفوف** (التكرار باقٍ)، فيها **4 أسماء مختلفة**.

- `countDistinct` يعطي 4.
- `approx_count_distinct` يعطي 4 مع `rsd = 0.05` ومع `rsd = 0.02`. مع بيانات صغيرة جدًا، HyperLogLog++ عادةً يعطي الرقم الصحيح.

هذه الأرقام (8 صفوف، 4 / 4 / 4) خرجت فعلًا من تشغيل الـ job على هذا الـ fixture.

## خطوة بخطوة

### 1. القراءة: `main`

```scala
val papers = spark.read.parquet(inputPath).select("authors_list")
```

نختار عمود `authors_list` فقط. لأن Parquet يخزّن كل عمود لوحده، Spark يقرأ هذا العمود فقط من القرص. ظهر هذا في الـ plan:
`ReadSchema: struct<authors_list:array<string>>`.

### 2. تجهيز الأسماء: `normalizedAuthorNames`

```scala
val rawNames = papers.select(explode(col("authors_list")).alias("raw_name"))
val singleSpaced = regexp_replace(col("raw_name"), "(?U)\\s+", " ")
val authorNames = rawNames
  .select(lower(trim(singleSpaced)).alias("author_name"))
  .filter(col("author_name").isNotNull && col("author_name") =!= "")
```

- `explode`: يحوّل الـ array إلى صف لكل اسم.
- `regexp_replace` مع `(?U)\s+`: يحوّل أي مجموعة مسافات إلى مسافة واحدة. `(?U)` تجعل `\s` تشمل مسافات Unicode مثل NBSP، وليس المسافة العادية وحدها.
- `trim` يحذف المسافات من الطرفين، و `lower` يوحّد حالة الأحرف.
- `filter` يحذف `null` والأسماء الفارغة.

**لا نستعمل `distinct` هنا.** التكرار يبقى عن قصد (السبب في قسم القرارات).

### 3. المقارنة: `compareAuthorCounts`

```scala
val cachedNames = authorNames.persist(StorageLevel.MEMORY_AND_DISK)
val nameRows = cachedNames.count()
```

- `persist` يحفظ الأسماء المنظّفة في الذاكرة (وعلى القرص إذا لم تكفِ الذاكرة).
- `count()` أول action. يقرأ Parquet، ويطبّق `explode` والتنظيف، ويملأ الـ cache، ويطبع عدد الصفوف.

بعد ذلك ثلاث aggregations على نفس الـ cache:

```scala
val exactQuery = cachedNames.agg(countDistinct("author_name"))
val (exact, exactMs) = timed(exactQuery.first().getLong(0))

val estimateQuery = cachedNames.agg(approx_count_distinct("author_name", rsd))
val (estimate, estimateMs) = timed(estimateQuery.first().getLong(0))
```

- لكل query نطبع الـ plan بـ `explain()` (هذا لا يشغّل أي job).
- `first()` هو الـ action الذي يشغّل الـ aggregation. `timed` يقيس وقته بـ `System.nanoTime`.
- قائمة `EstimateRsds = Seq(0.05, 0.02)` تعطي صفّي التقدير.
- في الـ `finally` ننفّذ `cachedNames.unpersist()`، فيتحرّر الـ cache حتى لو فشل الـ job.

**نسبة الخطأ (`absErrorPct`):**

```
abs_error_pct = |estimate - exact| / exact * 100
```

إذا كان `exact = 0`: الخطأ `0.0` إذا كان التقدير 0 أيضًا، وإلا يبقى فارغًا (`None`)، لأن القسمة على صفر غير معرّفة. في هذه الحالة `printResults` يطبع ملاحظة.

### 4. الطباعة والحفظ: `printResults` و `main`

```scala
printResults(results)
results.toDF()
  .coalesce(1)
  .write
  .mode("overwrite")
  .parquet(outputPath)
```

`results` هي `Seq` محلية فيها 3 صفوف فقط. لذلك الحفظ **لا يعيد** حساب الـ aggregations. `coalesce(1)` يعطي ملف Parquet واحدًا. الـ `SparkSession` يتوقف في `finally` حتى لو فشل الـ job.

## الـ actions في هذا الـ job

| Action | ماذا يفعل |
|---|---|
| `cachedNames.count()` | يقرأ Parquet، ويعمل `explode` والتنظيف، ويملأ الـ cache |
| `exactQuery.first()` | يشغّل `countDistinct` على الـ cache (مُقاس الوقت) |
| `estimateQuery.first()` مع 0.05 | يشغّل `approx_count_distinct` (مُقاس الوقت) |
| `estimateQuery.first()` مع 0.02 | يشغّل `approx_count_distinct` (مُقاس الوقت) |
| `write.parquet` | يكتب الصفوف الثلاثة المحلية |

`explain()` ليس action.

## أين يحدث الـ shuffle

من `explain()` على البيانات الكاملة:

- **`countDistinct` (exact):**
  - `Exchange hashpartitioning(author_name, 200)`: كل الأسماء (15 مليون صف) تتوزّع حسب الاسم، حتى يصل كل اسم مكرّر إلى نفس الـ partition ويُحذف تكراره.
  - بعدها `Exchange SinglePartition` لجمع العدّ النهائي.
  - هذا shuffle كبير، وهو سبب البطء.
- **`approx_count_distinct` (estimate):**
  - فيه `Exchange SinglePartition` فقط. كل partition تبني sketch صغيرًا من HyperLogLog، ثم تُدمج الـ sketches.
  - ما يتحرك عبر الـ shuffle هو الـ sketches الصغيرة، وليس الأسماء.

## ما معنى RSD والخطأ المقاس

- **RSD (relative standard deviation)** هو الدقة المطلوبة من HyperLogLog++، أي الانحراف المعياري المتوقع للتقدير كنسبة من الرقم الحقيقي.
  - `rsd = 0.05` يعني أن الخطأ النموذجي في حدود 5% تقريبًا.
  - `rsd = 0.02` يعني حوالي 2%.
- RSD أصغر يعني registers أكثر في الـ sketch: ذاكرة أكثر ودقة أعلى.
- RSD ليس حدًا أقصى مضمونًا للخطأ. هو قيمة إحصائية متوسطة، فالخطأ الفعلي في run واحد قد يكون أقل أو أكثر قليلًا.
- **الخطأ المقاس** (`abs_error_pct`) هو الفرق الفعلي بين التقدير والعدّ الدقيق في هذا الـ run.

## طريقة التشغيل

```
sbt "runMain HyperLogLogAuthors data/clean_data data/results/hll_final_check"
```

بدون arguments يستعمل الـ job `data/clean_data` و `data/results/hll_vs_exact`.

**Output schema:**

```
method: string, rsd: double, distinct_authors: bigint, abs_error_pct: double, runtime_ms: bigint
```

## النتائج المتحقق منها (البيانات الكاملة)

من الـ run على الكود الحالي (`data/results/hll_final_check`). قرأنا الـ Parquet بعد الكتابة: فيه 3 صفوف وهذا الـ schema.

- عدد صفوف الأسماء (مع التكرار): **15,371,200**

| method | rsd | distinct_authors | abs_error_pct |
|---|---|---:|---:|
| exact_countDistinct | – | 2,091,233 | 0.0 |
| approx_count_distinct | 0.05 | 2,011,788 | 3.7990 |
| approx_count_distinct | 0.02 | 2,039,423 | 2.4775 |

نفس الأعداد ونفس نسب الخطأ ظهرت أيضًا في الـ run السابق الذي كتب إلى `data/results/hll_vs_exact`.

**الأوقات (`runtime_ms`):** هذه قياسات من runs محددة على جهاز واحد (`local[*]`)، وتتغيّر من run لآخر.

| method | run الـ `hll_final_check` | run الـ `hll_vs_exact` |
|---|---:|---:|
| exact_countDistinct | 11,681 | 22,633 |
| approx rsd 0.05 | 1,026 | 1,140 |
| approx rsd 0.02 | 1,252 | 1,551 |

في كل الـ runs كان العدّ الدقيق أبطأ بكثير من التقدير. الفرق يأتي من الـ shuffle الكبير في `countDistinct`.

## القرارات وأسبابها

- **لماذا نُبقي التكرار؟** الهدف مقارنة الطريقتين وهما تؤديان نفس العمل: حذف التكرار ثم العدّ. لو حذفنا التكرار قبل المقارنة، لأخفينا الجزء الأثقل من عمل `countDistinct`، وأصبحت المقارنة غير عادلة.
- **لماذا نملأ الـ cache قبل قياس الوقت؟** بدون ذلك، أول query مُقاسة ستدفع ثمن قراءة Parquet والـ `explode` والتنظيف، والباقي لا. بعد `count()` تقرأ الطرق الثلاث نفس البيانات من الذاكرة، فالوقت يقيس الـ aggregation فقط.
- **لماذا `MEMORY_AND_DISK`؟** 15 مليون اسم قد لا تتسع كلها في الذاكرة. ما لا يتسع يُحفظ على القرص بدل أن يُعاد حسابه.
- **لماذا `first()`؟** نتيجة كل aggregation صف واحد. `first()` يشغّل الـ job ويعيد هذا الصف.

## أسئلة متوقعة للنقاش

1. **لماذا HyperLogLog أسرع من `countDistinct`؟**
   `countDistinct` ينقل كل الأسماء عبر shuffle حتى يحذف التكرار. HyperLogLog يبني sketch صغيرًا في كل partition وينقل الـ sketches فقط.

2. **هل `rsd = 0.02` يضمن أن الخطأ أقل من 2%؟**
   لا. هو الانحراف المعياري المتوقع. في الـ run عندنا كان الخطأ 2.4775%، وهذا ضمن المعقول لتقدير إحصائي.

3. **ماذا يحدث لو كانت كل الأسماء فارغة؟**
   بعد الـ `filter` لا يبقى أي صف، فيكون `exact = 0`. التقديران 0 أيضًا، فالخطأ `0.0` وتُطبع ملاحظة. جرّبنا ذلك بـ fixture كل أسمائه فارغة، فأعطى 0 / 0 / 0.
