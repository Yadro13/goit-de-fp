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

### Що вийшло

У MySQL завантажив **155 861 біографію** та **316 834 результати виступів**. У вхідному Kafka-топіку отримав по повідомленню на кожен виступ. Spark обробив їх за **7 мікробатчів**. Після перевірки зросту, ваги та об’єднання з біографіями у підрахунок потрапило **226 887 рядків виступів**.

У вихідному Kafka-топіку та MySQL отримав по **12 373 оновлення агрегатів**. Звірив обидва виходи за ключем групи та `batch_id`, включно із середніми, кількістю виступів і часом розрахунку. Для **10 905 підсумкових груп** окремо перевірив середні й кількість виступів за початковими CSV та контрольним SQL-запитом.

На скриншотах показав по одній групі для Bronze, Gold, Silver та `No medal`. У кожній категорії взяв групу з найбільшим `event_count`. В обох місцях видно той самий зріз.

![Kafka · повідомлення з athlete_medal_stats](screenshots/streaming/01-kafka.png)

![MySQL · підсумкові значення у streaming_avg_stats](screenshots/streaming/02-mysql.png)

### Що буде при повторі мікробатчу

Зараз у `foreachBatch` спочатку пишу в Kafka, потім у MySQL. Якщо Kafka вже підтвердила запис, а MySQL повернув помилку, після перезапуску з тим самим checkpoint Spark може повторно виконати цей мікробатч. Якщо повтор вдасться, MySQL отримає пропущені рядки, а в Kafka частина повідомлень може з’явитися вдруге. Якщо MySQL встиг записати частину рядків до збою, вони теж можуть дублюватися. [Spark · foreachBatch](https://spark.apache.org/docs/4.2.1/streaming/apis-on-dataframes-and-datasets.html#foreachbatch)

Для дедуплікації я б використав комбінацію **ключ групи + `batch_id`**. Одну й ту саму групу Spark може оновити в батчах 3 і 6, і обидва оновлення потрібні для історії. А повтор тієї самої групи з батчу 6 — це повторна доставка. Ключ групи тут складається з `sport`, `medal`, `sex` і `country_noc`.

- **MySQL.** Додав би унікальний індекс за цією комбінацією і робив би upsert, щоб повтор оновив наявний рядок без створення другого.
- **Kafka.** Передавав би той самий ідентифікатор оновлення. Consumer зберігав би оброблені ідентифікатори між перезапусками, щоб пропускати повтори. Kafka може зберігати кілька повідомлень з одним ключем. [Spark · запис у Kafka](https://spark.apache.org/docs/4.2.1/streaming/structured-streaming-kafka-integration.html#writing-data-to-kafka)

Якщо кілька прогонів із різними checkpoint пишуть у ті самі місця, до ключа додав би окремий ID для кожного checkpoint. Нумерація `batch_id` у них може збігатися. Така дедуплікація захищає від подвійної обробки в кожному приймачі. Між двома записами все одно може бути проміжок, коли оновлення вже є в Kafka, а в MySQL ще немає.

### Як запустити

Команди запускаю з кореня проєкту в Ubuntu під WSL. Потрібні Docker Compose та Python 3 для створення локального `.env`. У контейнерах використовую MySQL 8.4, Apache Kafka 4.4.0 і Spark/PySpark 4.2.1. `spark-submit` завантажує Kafka-конектор для Spark 4.2.1 і MySQL Connector/J 8.0.32 під час першого запуску.

Поклав оригінальні `athlete_bio.csv` та `athlete_event_results.csv` в `data/`. Для нового локального запуску їх можна скачати командами нижче.

~~~bash
mkdir -p data
for table in athlete_bio athlete_event_results; do
  curl -fsSL "https://ftp.goit.study/neoversity/$table.csv" -o "data/$table.csv"
done
python3 streaming/setup_env.py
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
