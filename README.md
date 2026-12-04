# GoIT Data Engineering · Фінальний проєкт

## Частина 1 · Kafka + PySpark

Взяв два CSV курсу й завантажив їх у локальний MySQL. Результати виступів публікую з MySQL у Kafka, а біографії читаю через JDBC як статичний довідник. Spark збагачує потік, рахує середні й через один `foreachBatch` записує агрегати у вихідний топік та в окрему таблицю MySQL.

### Як працює пайплайн

1. Читаю `olympic_dataset.athlete_bio` через MySQL Connector/J. Прибираю пробіли по краях, у тому числі нерозривні, й залишаю рядки, у яких і зріст, і вага мають числове значення.
2. Публікую кожен рядок `olympic_dataset.athlete_event_results` як JSON у топік `athlete_event_results`. Spark читає топік через `readStream` і розкладає поля JSON по колонках.
3. Роблю `inner join` за `athlete_id`. Порожню медаль зберігаю як окрему категорію `No medal`. Середні рахую для кожної комбінації `sport`, `medal`, `sex`, `country_noc`. `event_count` показує, зі скількох рядків виступів склалося середнє, а `timestamp` — коли Spark його порахував, у UTC.
4. З `foreachBatch` записую те саме оновлення в `athlete_medal_stats` і `olympic_dataset.streaming_avg_stats`. У режимі `update` група з’являється в новому мікробатчі, коли до неї надійшли нові дані. Тому для остаточного результату групи беру її рядок з найбільшим `batch_id`.

#### Чий код країни використовую

Поле `country_noc` є в обох джерелах. Звірив їх за `athlete_id` й отримав **4 547 рядків виступів**, де коди різняться. У завданні йдеться про країну атлета, тому після об’єднання агрегую за `athlete_bio.country_noc`. У вхідному повідомленні Kafka зберігаю також оригінальний `country_noc` із таблиці результатів. [Біографії](https://ftp.goit.study/neoversity/athlete_bio.csv) · [Результати виступів](https://ftp.goit.study/neoversity/athlete_event_results.csv)

### Початковий прогін

У MySQL завантажив **155 861 біографію** та **316 834 результати виступів**. У вхідному Kafka-топіку отримав по повідомленню на кожен виступ. Spark обробив їх за **7 мікробатчів**. Після перевірки зросту, ваги та об’єднання з біографіями у підрахунок потрапило **226 887 рядків виступів**.

У вихідному Kafka-топіку та MySQL отримав по **12 373 оновлення агрегатів**. Звірив обидва виходи за ключем групи та `batch_id`, включно із середніми, кількістю виступів і часом розрахунку. Для **10 905 підсумкових груп** окремо перевірив середні й кількість виступів за початковими CSV та контрольним SQL-запитом.

На скриншотах показав по одній групі для Bronze, Gold, Silver та `No medal`. У кожній категорії взяв групу з найбільшим `event_count`. В обох місцях видно той самий зріз.

![Kafka · повідомлення з athlete_medal_stats](screenshots/streaming/01-kafka.png)

![MySQL · підсумкові значення у streaming_avg_stats](screenshots/streaming/02-mysql.png)

### Як відновлююся після повтору мікробатчу

У `foreachBatch` спочатку пишу в Kafka, потім у MySQL. Якщо процес упаде між цими записами або перед тим, як Spark зафіксує виконання батчу, він може повторити мікробатч із тим самим `batch_id`. Обидва записи залишаються окремими операціями. [Spark · foreachBatch](https://spark.apache.org/docs/4.2.1/streaming/apis-on-dataframes-and-datasets.html#foreachbatch)

Кожне оновлення має `update_id`. Обчислюю його як SHA-256 від ID checkpoint, `batch_id` і чотирьох полів групи. ID зберігаю у файлі в checkpoint. Тому під час повтору тієї самої групи в тому самому батчі ідентифікатор зберігається, а в наступному батчі група отримає новий. Для повтору використовую той самий checkpoint, код розрахунку й довідник біографій.

- **MySQL.** `update_id` має унікальний індекс. Записую оновлення через `INSERT ... ON DUPLICATE KEY UPDATE`. При повторі зберігається перший рядок для цього ID. [Код запису](streaming/mysql_sink.py)
- **Kafka.** Залишаю ключ групи, а `update_id` додаю до JSON. Consumer зберігає результат у SQLite з первинним ключем `update_id` і підтверджує офсети після коміту SQLite. Після перезапуску використовує той самий файл і групу. У Kafka повторні повідомлення залишаються, а в SQLite кожне оновлення застосовується один раз. [Код consumer](streaming/consume_updates.py) · [Spark · запис у Kafka](https://spark.apache.org/docs/4.2.1/streaming/structured-streaming-kafka-integration.html#writing-data-to-kafka)

#### Як відтворюю збій

На свіжому стенді `hometasks-fp-dedup` публікую вхідні події один раз. Для ще одного чистого експерименту задаю нове `COMPOSE_PROJECT_NAME` перед підготовкою MySQL і топіків з розділу нижче. Перший запуск зупиняю після Kafka, щоб consumer встиг зберегти ці повідомлення. Другий зупиняю після MySQL, щоб перевірити повтор уже записаних у MySQL рядків. Третій запускаю з тим самим checkpoint без примусової помилки. Обидві команди з `--fail-after` мають завершитися помилкою в батчі 0.

~~~bash
docker compose run --rm spark /app/pipeline.py publish
docker compose run --rm spark /app/pipeline.py run --available-now --fail-after kafka
docker compose run --rm --entrypoint python3 spark /app/consume_updates.py --idle-timeout 18
docker compose run --rm spark /app/pipeline.py run --available-now --fail-after mysql
docker compose run --rm spark /app/pipeline.py run --available-now
docker compose run --rm --entrypoint python3 spark /app/consume_updates.py --idle-timeout 18
~~~

У прогоні на тих самих **316 834 подіях** батч 0 дав 2 569 оновлень.

| Коли перевірив | Повідомлень у Kafka | Рядків у MySQL |
| --- | ---: | ---: |
| Після збою одразу за записом у Kafka | 2 569 | 0 |
| Після повтору й збою одразу за записом у MySQL | 5 138 | 2 569 |
| Після завершення повторного прогону | 17 511 | 12 373 |

Після перезапуску consumer пропустив **5 138 повторів** і зберіг у SQLite **12 373 унікальні оновлення**. Звірив значення за кожним `update_id` у Kafka, MySQL та SQLite. Підсумкові середні й кількість виступів для всіх **10 905 груп** збіглися з контрольним розрахунком із CSV.

### Як запустити

Команди запускаю з кореня проєкту в Ubuntu під WSL. Потрібні Docker Compose та Python 3 для створення локального `.env`. У контейнерах використовую MySQL 8.4, Apache Kafka 4.4.0 і Spark/PySpark 4.2.1. `spark-submit` завантажує Kafka-конектор для Spark 4.2.1 і MySQL Connector/J 8.0.32 під час першого запуску.

Поклав оригінальні `athlete_bio.csv` та `athlete_event_results.csv` в `data/`. Для нового локального запуску їх можна скачати командами нижче.

~~~bash
mkdir -p data
for table in athlete_bio athlete_event_results; do
  curl -fsSL "https://ftp.goit.study/neoversity/$table.csv" -o "data/$table.csv"
done
python3 streaming/setup_env.py
docker compose build spark
docker compose up -d --wait mysql kafka
for topic in athlete_event_results athlete_medal_stats; do
  docker compose exec -T kafka /opt/kafka/bin/kafka-topics.sh \
    --bootstrap-server kafka:9092 --create --if-not-exists \
    --topic "$topic" --partitions 3 --replication-factor 1
done
~~~

MySQL завантажує CSV під час першої ініціалізації свого тому. Паролі генеруються один раз у локальному `.env`. Для одного прогону публікую вихідні дані один раз. Після цього `--available-now` обробляє доступні на старті повідомлення мікробатчами й завершує процес.

~~~bash
docker compose run --rm spark /app/pipeline.py publish
docker compose run --rm spark /app/pipeline.py run --available-now
~~~

Щоб застосовувати оновлення з Kafka й зберігати стан між запусками, запускаю consumer окремо.

~~~bash
docker compose run --rm --entrypoint python3 spark /app/consume_updates.py
~~~

Для звичайного стримінгу запускаю `run` без `--available-now`. Spark продовжує читати Kafka, а між запусками зберігає офсети й стан агрегатів у checkpoint. Команда `publish` щоразу надсилає весь набір, тому її повтор додає ще одну копію виступів у вхідний потік.

Щоб подивитися результати напряму, використовую консольний consumer і MySQL-клієнт.

~~~bash
docker compose exec -T kafka /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server kafka:9092 --topic athlete_medal_stats \
  --from-beginning --max-messages 5

docker compose exec -T mysql sh -c \
  'MYSQL_PWD="$MYSQL_PASSWORD" mysql -u olympics olympic_dataset --table \
  -e "SELECT * FROM streaming_avg_stats ORDER BY batch_id DESC, id DESC LIMIT 5;"'
~~~

## Частина 2 · Batch Data Lake

Взяв ті самі два CSV і провів їх через Landing → Bronze → Silver → Gold. В Airflow це один DAG із трьома послідовними Spark jobs. Кожну запускаю через `SparkSubmitOperator` з підключенням `spark_default` і майстром `local[2]`.

### Як ідуть дані

1. `landing_to_bronze.py` завантажує два оригінальні CSV з HTTPS-адреси GoIT в `landing/`. Spark читає їх із заголовками й записує в `bronze/{table}` як Parquet.
2. `bronze_to_silver.py` читає Bronze. Спочатку переводжу зріст і вагу в числовий тип. Потім чищу всі текстові колонки через Python UDF із регулярним виразом із курсу, видаляю повні дублікати й пишу в `silver/{table}`.
3. `silver_to_gold.py` з’єднує Silver-таблиці за `athlete_id`. Як і в першій частині, беру `country_noc` із біографії. Рахую середні зріст і вагу за `sport`, `medal`, `sex` та `country_noc`. Для відсутньої медалі залишаю групу `No medal`. Spark рахує кожне середнє за наявними числами цього показника й пише результат із часом розрахунку в UTC у `gold/avg_stats`.

### Що вийшло в Airflow

Обидва запуски завершилися успішно. SHA‑256 обох файлів у Landing збіглися з файлами першої частини. У Bronze було **155 861 біографія** і **316 834 результати виступів**. У Silver залишилися всі біографії та **315 626 результатів** після видалення 1 208 дублікатів. Після об’єднання отримав **315 619 рядків виступів**. У Gold вийшло по **12 666 груп** в обох варіантах. Середні кожної групи звірив з окремим розрахунком на вихідних CSV.

Нижче три виводи `df.show()` з логів і граф основного запуску `fp-batch-midpoint`. У Bronze і Silver показав ту саму таблицю результатів. [Основний запуск Airflow](http://127.0.0.1:18708/dags/olympic_batch_lake/runs/fp-batch-midpoint/)

![Airflow · Landing → Bronze · df.show()](screenshots/batch/01-landing-to-bronze.png)

![Airflow · Bronze → Silver · df.show()](screenshots/batch/02-bronze-to-silver.png)

![Airflow · Silver → Gold · df.show()](screenshots/batch/03-silver-to-gold.png)

![Airflow · три успішні задачі DAG](screenshots/batch/04-dag-graph.png)

### Вага з діапазоном · середина чи NULL

У CSV є вага у вигляді діапазону, наприклад `58-60`. Якщо пропустити її через текстову функцію курсу, дефіс зникне й вийде `5860`. Тому в Silver розбираю вагу перед очищенням тексту. В основному запуску для цього значення беру **59 кг**. У контрольному записую `NULL` у поле ваги. В обох випадках залишаю сам виступ і враховую зріст, якщо він є.

| Що порівняв | Діапазон як `NULL` | Середина діапазону |
| --- | ---: | ---: |
| Атлетів із числовою вагою в Silver | 104 153 | 105 090 |
| Виступів із числовою вагою після об’єднання | 226 872 | 229 373 |
| Груп із середньою вагою в Gold | 10 905 | 10 944 |

Взяв середину, бо вона дає змогу врахувати вагу **937 атлетів** ще у **2 501 рядку виступів** і порахувати середню вагу ще для **39 груп**. У **321** групі, де середня вага вже була в контрольному варіанті, вона змінилася. У 176 зросла, у 145 зменшилася. Медіанна абсолютна зміна серед цих груп — **1,27 кг**, а у 186 групах зміна склала щонайменше 1 кг. Середній зріст збігся в усіх групах. [Скрипт порівняння](batch/jobs/compare_weights.py)

Найбільший зсув був у чоловічому дзюдо без медалі для `GUM`. Середня вага зросла з **84,33 до 136,20 кг**, коли до трьох вимірів додалися два виступи з оцінкою 214 кг із діапазону `210-218`. У такій малій групі навіть два виступи багато важать для середнього. Тому середину діапазону використовую як наближення й зберігаю контрольний варіант для порівняння.

### Як запустити Batch

Airflow 3.4.0 і Spark 4.2.1 працюють у контейнері з Docker Compose. Airflow запускає окремий процес `spark-submit` для кожної задачі. Дані всіх шарів залишаються в Docker-томі `lake`.

~~~bash
python3 batch/setup_env.py
batch() { docker compose --env-file batch/.env -f compose.batch.yaml "$@"; }
batch up -d --build
~~~

Коли Airflow відкриється, запускаю DAG `olympic_batch_lake` вручну. Політика `midpoint` стоїть за замовчуванням. Для контрольного прогону задаю `weight_ranges=null`. Його шари пишуться окремо в `comparison/without_ranges/` у тому самому томі. [Локальний Airflow UI](http://127.0.0.1:18708)

Два запуски можна поставити в чергу й через CLI. Для повторних запусків задаю нові `run-id`.

~~~bash
batch exec -T airflow airflow dags trigger olympic_batch_lake \
  --run-id example-midpoint --conf '{"weight_ranges":"midpoint"}'
batch exec -T airflow airflow dags trigger olympic_batch_lake \
  --run-id example-no-ranges --conf '{"weight_ranges":"null"}'
~~~

Після успішного завершення обох запусків порівнюю збережені Gold-таблиці та кількість наявних значень ваги з Silver.

~~~bash
batch exec -T airflow spark-submit --master 'local[2]' \
  --conf spark.ui.enabled=false --conf spark.sql.shuffle.partitions=4 \
  /opt/airflow/jobs/compare_weights.py
~~~
