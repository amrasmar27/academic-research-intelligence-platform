# الأوراق المتشابهة بـ MinHash + LSH (`SimilarPapers.scala`)

## نظرة عامة

الهدف: لكل ورقة نجد **حتى 5 أوراق تشبهها** في النص (العنوان + الـ abstract)، من نفس الـ archive (مثل `cs` أو `math`).

مقارنة كل ورقة بكل ورقة (all-pairs) مكلفة جدًا: 50,000 ورقة تعطي أكثر من مليار زوج. لذلك الـ job يعمل على مرحلتين:

1. **اختيار المرشحين (candidates):** `MinHashLSH` يضع الأوراق في buckets. الأوراق التي تقع في نفس الـ bucket ومن نفس الـ archive تصبح أزواجًا مرشحة.
2. **حساب التشابه الحقيقي:** لكل زوج مرشح نحسب **Jaccard الدقيق** على مجموعات الـ shingles الأصلية.

```
data/clean_data -> paperTexts -> samplePapers -> buildShingleSets (cache)
  -> lshBucketEntries -> findCandidatePairs -> scoreCandidatePairs
  -> rankTopMatches -> Parquet
```

- الملف: `src/main/scala/SimilarPapers.scala` (على branch `fathi/task-02-similar-papers`)
- يحتاج `spark-mllib` بنفس نسخة Spark (`4.0.1`)، وقد أُضيف إلى `build.sbt`.
- الـ input الافتراضي: `data/clean_data`
- الـ output الافتراضي: `data/results/similar_papers`
- حجم العينة الافتراضي: `50000`

## خطوة بخطوة

### 1. النص والـ archive: `paperTexts`

```scala
col("id").alias("paper_id"),
substring_index(col("primary_category"), ".", 1).alias("archive"),
concat_ws(" ", col("title"), col("abstract")).alias("text")
```

- البيانات النظيفة لا تحتوي عمود `archive`، فنستخرجه من `primary_category` حسب convention الـ repo: الجزء قبل النقطة.
  - `cs.LG` يصبح `cs`.
  - `quant-ph` يبقى `quant-ph`.
- العنوان والـ abstract يُدمجان في نص واحد بينهما مسافة.
- نقرأ 4 أعمدة فقط: `id, title, abstract, primary_category`. ظهر هذا في الـ plan.

### 2. العينة: `samplePapers`

```scala
val hashedPapers = papers.withColumn("sample_hash", xxhash64(col("paper_id")))
```

**قاعدة العينة:** نحسب `xxhash64` لكل `paper_id`، ونأخذ الأوراق ذات **أصغر N قيمة hash**.

- action صغير يرتّب قيم الـ hash ويأخذ أول N (`orderBy` ثم `limit`)، ثم يُرجع عددها وأكبر قيمة فيها (`agg(count, max)`). هذا العدد هو الذي يُطبع كـ `Sampled papers`.
- بعدها `filter(sample_hash <= cutoff)` موزّع على كل الـ partitions.

لماذا هذه القاعدة؟

- **تتكرر نفس العينة دائمًا:** الـ hash يعتمد على الـ id فقط، وليس على ترتيب الملفات أو عدد الـ cores.
- **لا تتجاوز N.**
- **عينة الـ 50k جزء من عينة الـ 200k:** أصغر 50,000 hash موجودة داخل أصغر 200,000.

### 3. الـ shingles: `buildShingleSets`

| المرحلة | الأداة | ماذا تفعل |
|---|---|---|
| tokenization | `RegexTokenizer` | تحوّل النص إلى lowercase، وتقطعه عند أي حرف ليس حرفًا أو رقمًا (`[^\p{L}\p{N}]+`)، وتحذف الكلمات الأقصر من حرفين |
| stop words | `StopWordsRemover` | تحذف الكلمات الشائعة بالإنجليزية (the, of, for, ...) |
| two-word shingles | `NGram(2)` | كل كلمتين متتاليتين تصبحان shingle واحدًا |
| distinct | `array_distinct` | كل shingle يظهر مرة واحدة في مجموعة الورقة |

مثال على عنوان: `Graph Neural Networks for Node Classification`

```
tokens  : [graph, neural, networks, for, node, classification]
words   : [graph, neural, networks, node, classification]        ("for" حُذفت)
shingles: [graph neural, neural networks, networks node, node classification]
```

لاحظ أن الـ shingles تُبنى **بعد** حذف الـ stop words، فـ `networks node` تجمع كلمتين كانت بينهما `for`.

الورقة التي لا يبقى لها أي shingle (مثلًا نص كله stop words) تُحذف بـ `filter(size(shingles) > 0)`.

### 4. التحويل إلى vectors والـ buckets: `lshBucketEntries`

**`HashingTF` (binary):**

- كل shingle يُحوَّل إلى رقم index في vector طوله `2^20`. القيمة دائمًا `1.0` لأن `setBinary(true)`.
- الـ vector يمثّل **وجود** الـ shingle، وليس عدد مرات ظهوره. وهذا ما يحتاجه Jaccard لأنه يعمل على مجموعات.
- قد يأخذ shingle-ان مختلفان نفس الـ index (hash collision). هذا يؤثر فقط على اختيار المرشحين، وليس على الـ score النهائي.

**`MinHashLSH`:**

- `setNumHashTables(5)`: 5 hash tables، وكل table تعطي قيمة MinHash واحدة لكل ورقة.
- `setSeed(42)`: نفس دوال الـ hash في كل run.
- احتمال أن تتساوى قيمة MinHash لورقتين في table واحدة يساوي تقريبًا Jaccard بينهما. لذلك الأوراق المتشابهة تقع غالبًا في نفس الـ bucket.
- مع 5 tables، احتمال أن يصبح زوج مرشحًا هو تقريبًا `1 - (1 - J)^5`:
  - `J = 0.5` يعطي حوالي 0.97.
  - `J = 0.1` يعطي حوالي 0.41.
- بعد `posexplode` يصبح لكل ورقة 5 صفوف: `(paper_id, archive, hash_table, bucket)`.

### 5. الأزواج المرشحة: `findCandidatePairs`

```scala
leftEntries
  .join(rightEntries, Seq("archive", "hash_table", "bucket"))
  .filter(col("paper_a") < col("paper_b"))
  .select("paper_a", "paper_b")
  .distinct()
```

- **self-join** على `archive, hash_table, bucket`. الزوج مرشح إذا كانت الورقتان في نفس الـ bucket، في نفس الـ hash table، **ومن نفس الـ archive**.
- الـ archive جزء من مفتاح الـ join نفسه، فلا يُبنى أي زوج بين archives مختلفة أصلًا.
- `paper_a < paper_b` يحذف الـ self-match (الورقة مع نفسها) ويحذف نسخة الزوج المعكوسة (`B, A`).
- `distinct()` يحذف تكرار الزوج إذا التقت الورقتان في أكثر من hash table.

**هذه الخطوة تختار المرشحين فقط، ولا تحسب أي score.**

### 6. حساب Jaccard الدقيق: `scoreCandidatePairs`

```scala
val intersectionSize = size(array_intersect(col("shingles_a"), col("shingles_b")))
val unionSize        = size(array_union(col("shingles_a"), col("shingles_b")))
```

- نربط كل زوج بمجموعة shingles الورقة الأولى (`join` على `paper_a`) ثم الثانية (`join` على `paper_b`).
- `similarity = intersectionSize / unionSize` على **الـ shingles الأصلية (نصوص)**، وليس على الـ vectors. لذلك الـ score دقيق ولا يتأثر بـ collisions الـ `HashingTF` أو MinHash.
- الأزواج التي `similarity = 0` تُحذف. هذه أزواج دخلت المرشحين بسبب hash collision فقط، ولا تشترك في أي shingle.

**هذه الخطوة تحسب الـ score النهائي.**

#### مثال Jaccard صغير

```
A = {graph neural, neural networks, node classification}
B = {graph neural, neural networks, link prediction, prediction tasks}

intersectionSize = |{graph neural, neural networks}| = 2
unionSize        = |A ∪ B| = 5
similarity       = 2 / 5 = 0.4
```

مجموعتان متطابقتان تعطيان `1.0`.

### 7. ترتيب أفضل 5: `rankTopMatches`

```scala
val byPaper = Window
  .partitionBy("paper_id")
  .orderBy(desc("similarity"), asc("neighbor_id"))
```

- كل زوج `(A, B, s)` يتحول بـ `explode` إلى صفين: `(A → B, s)` و `(B → A, s)`، فيدخل الزوج في ranking الورقتين.
- `row_number()` على الـ window يعطي `rank`. الترتيب حسب `similarity` تنازليًا، وعند التساوي حسب `neighbor_id` تصاعديًا، فتكون النتيجة ثابتة في كل run.
- نأخذ `rank <= 5`.

مثال على الـ tie-break من الـ fixture: ورقة `P` لها جيران بـ similarity:
`N5 = 0.9`, `N1 = N3 = N7 = 0.5`, `N2 = N4 = 0.2`, `N6 = 0.1`

| rank | neighbor_id | similarity |
|---:|---|---:|
| 1 | N5 | 0.9 |
| 2 | N1 | 0.5 |
| 3 | N3 | 0.5 |
| 4 | N7 | 0.5 |
| 5 | N2 | 0.2 |

`N4` خرج لأنه يتساوى مع `N2` لكن الـ id تبعه أكبر. و `N6` خرج لأن الـ similarity تبعه أقل.

### 8. الكتابة: `writeTopMatches` و `main`

- `writeTopMatches` يبني `shingleSets`، ويعمل `persist`، ويشغّل باقي المراحل، ويطبع الـ plan بـ `explain()`، ثم يكتب Parquet.
- `main` يقرأ الـ arguments، ويشغّل `samplePapers` ثم `writeTopMatches`، ويطبع الوقت الكلي.

## ماذا يُخزَّن في الـ cache

مرحلة واحدة فقط: `shingleSets` بـ `MEMORY_AND_DISK`. السبب أنها تُستعمل 4 مرات:

1. `count()`: يملأ الـ cache ويطبع عدد الأوراق التي بقيت بعد الـ shingling.
2. `MinHashLSH.fit`: يقرأ صفًا واحدًا ليعرف طول الـ vector.
3. `lshBucketEntries`: على جهتي الـ self-join.
4. `scoreCandidatePairs`: لجلب shingles كل من `paper_a` و `paper_b`.

بدون الـ cache، كل استعمال كان سيعيد قراءة Parquet والـ tokenization. `unpersist()` في `finally`، و `spark.stop()` في `finally` آخر داخل `main`. لذلك يتحرّر الـ cache ويتوقف Spark حتى لو فشل الـ job.

## أين الـ joins والـ shuffles

من `explain()` على `topMatches` (run الـ 50k):

| # | الـ shuffle | لماذا |
|---|---|---|
| 1 | `hashpartitioning(archive, hash_table, bucket)` على الجهتين | الـ self-join على الـ buckets |
| 2 | `hashpartitioning(paper_a, paper_b)` | `distinct()` لحذف الأزواج المكررة |
| 3 | `hashpartitioning(paper_a)` على الأزواج وعلى الـ shingles | أول join للـ scoring |
| 4 | `hashpartitioning(paper_b)` على الجهتين | ثاني join للـ scoring |
| 5 | `hashpartitioning(paper_id)` | الـ window للـ ranking |

- Spark 4 أضاف `WindowGroupLimit` قبل الـ shuffle الأخير، فكل partition ترسل أفضل 5 فقط لكل ورقة.
- لا يوجد Cartesian product، ولا `collect` للبيانات، ولا `repartition`.

**أثقل shuffle هو رقم 4.** كل زوج مرشح يحمل مصفوفة shingles كاملة لكل ورقة.

## لماذا قد يكون لورقة أقل من 5 جيران

- **LSH لم يجد مرشحين كافيين:** الورقة لم تلتقِ مع أوراق أخرى من نفس الـ archive في أي bucket.
- **الـ archive صغير:** لا توجد أوراق كثيرة يمكن مقارنتها بها.
- **حذف الأزواج بـ `similarity = 0`:** بعض المرشحين لا يشتركون في أي shingle.
- **ورقة بلا أي مرشح** لا تظهر في الـ output أبدًا.

## طريقة التشغيل

```
sbt "runMain SimilarPapers data/clean_data data/results/similar_papers 50000"
```

الـ arguments: `inputPath outputPath sampleSize`. كلها اختيارية، والقيم الافتراضية مذكورة في النظرة العامة.

**Output schema:**

```
paper_id: string, neighbor_id: string, rank: int, similarity: double
```

## النتائج المتحقق منها

### Fixture صغير (متحقق)

- مجموعتان متطابقتان تعطيان `1.0`، وتداخل جزئي (2 من 5) يعطي `0.4`.
- زوج التقى في hash table-ين يظهر مرة واحدة.
- لا self-match، ولا زوج بين archives مختلفة.
- الـ Top 5 يحترم الـ tie-break (الجدول أعلاه)، وكل زوج يظهر في ranking الورقتين.
- end-to-end:
  - `p1` (`cs.LG`) و `p2` (`cs.AI`) بنفس النص أعطيا `1.0` و rank 1.
  - `p3` (`math.CO`) بنفس النص لم يظهر، لأن الـ archive مختلف.
  - ورقة نصها كله stop words لم تظهر.

### 50,000 ورقة (متحقق)

من الـ run بالكود الحالي. الأرقام قُرئت من الـ Parquet بعد الكتابة، بدون إعادة تشغيل الـ pipeline.

| البند | القيمة |
|---|---:|
| Sampled papers | 50,000 |
| بقيت بعد الـ shingling | 50,000 |
| لها جار واحد على الأقل | 38,719 |
| صفوف الـ output | 145,488 |
| الوقت الكلي (قياس من هذا الـ run) | 103.2 s |

توزيع عدد الجيران:

| عدد الجيران | عدد الأوراق |
|---:|---:|
| 1 | 6,603 |
| 2 | 4,411 |
| 3 | 3,060 |
| 4 | 2,342 |
| 5 | 22,303 |

- similarity بين 0.0025 و 0.962. المتوسط 0.0136. 10 صفوف فقط فيها similarity ≥ 0.5.
- فحوص على الـ output كلها صفر:
  - لا self-matches.
  - لا صفوف بين archives مختلفة (تحققنا بربط الـ output مع `primary_category` من `clean_data`).
  - لا تكرار في `(paper_id, rank)` أو `(paper_id, neighbor_id)`.
  - لا مخالفات لترتيب الـ rank أو الـ tie-break.

**حجم الـ buckets (فحص منفصل على نفس عينة الـ 50k):**

- أكبر bucket فيه 350 ورقة.
- 560,375 زوجًا مرشحًا بعد `distinct`.
- أغلب المرشحين تشابههم ضعيف (الـ median حوالي 0.006). هذا متوقع لعينة صغيرة من 3,224,542 ورقة.
- لم نضع حدًا لحجم الـ bucket في هذا الحجم.

### 200,000 ورقة (غير متحقق: لم يكتمل)

```
sbt "runMain SimilarPapers data/clean_data data/results/similar_papers_200k 200000"
```

- **ما اكتمل:** العينة (200,000)، والـ shingling (200,000 ورقة)، والـ LSH. فحص الـ buckets أعطى أكبر bucket بـ 1,355 ورقة و 8,931,985 زوجًا مرشحًا.
- **أين توقف:** أوقفناه في مرحلة الـ scoring، في الـ join مع `shingles_a` ثم الـ shuffle حسب `paper_b`.
  - كل زوج من الـ 8.9 مليون يحمل مصفوفة الـ shingles كاملة.
  - القرص كان مشبعًا، والـ CPU شبه متوقف، والذاكرة الحرة على الجهاز قليلة.
- **لا يوجد output متحقق منه لـ 200k.** النتائج المعتمدة هي نتائج الـ 50k.

## القرارات وأسبابها

- **الـ archive في مفتاح الـ join:** يمنع الأزواج بين archives مختلفة، ويقلل الأزواج المرشحة.
- **Jaccard دقيق بعد LSH:** LSH سريع لكنه تقريبي وفيه collisions. لذلك يختار المرشحين فقط، والـ score النهائي يأتي من المقارنة الدقيقة على الـ shingles.
- **حذف الـ stop words قبل الـ shingles:** بدونه، shingles مثل `of the` تظهر في أغلب الأوراق، فتخلق buckets ضخمة بأزواج لا معنى لها.
- **`similarity > 0`:** زوج لا يشترك في أي shingle ليس "مشابهًا"، حتى لو جمعه LSH.
- **cache لمرحلة واحدة فقط:** فقط `shingleSets` يُعاد استعماله وحسابه مكلف. باقي المراحل تُحسب مرة واحدة.

## أسئلة متوقعة للنقاش

1. **ما الفرق بين دور MinHash LSH ودور Jaccard في هذا الـ job؟**
   MinHash LSH يختار الأزواج المرشحة بسرعة، بدل مقارنة كل الأزواج. Jaccard الدقيق على الـ shingles الأصلية يحسب الـ score النهائي لكل مرشح.

2. **لماذا لا يظهر زوج بين ورقة `cs` وورقة `math` حتى لو كان نصهما متطابقًا؟**
   لأن `archive` جزء من مفتاح الـ join في `findCandidatePairs`، فالزوج لا يُبنى أصلًا. الـ fixture `p1` / `p3` أثبت ذلك.

3. **لماذا فشل الـ 200k وما الحل؟**
   عدد المرشحين زاد حوالي 16 مرة (من 560 ألفًا إلى 8.9 مليون). الـ scoring ينقل مصفوفة shingles كاملة مع كل زوج، فكان الـ shuffle كبيرًا جدًا على القرص.
   حلول ممكنة (لم تُنفَّذ بعد):
   - استبدال كل shingle برقم integer قبل الـ scoring. Jaccard يبقى دقيقًا، والـ shuffle أصغر بكثير.
   - وضع حد لحجم الـ bucket، مع خسارة بعض الأزواج.
