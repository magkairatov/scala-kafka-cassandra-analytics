# Микросервис 018 для мониторинга переводам по странам
# Kafka Stream Processing System

## 📋 Описание проекта

Высокопроизводительная система потоковой обработки данных, построенная на Scala с использованием Akka Streams. Проект реализует реактивную архитектуру для обработки финансовых транзакций в реальном времени с поддержкой агрегации, расчета аналитических метрик и отправки уведомлений.

### Основные возможности

- 🔄 **Потоковая обработка**: Обработка данных из Kafka в реальном времени с использованием Akka Streams
- 📊 **Аналитика**: Расчет агрегированных метрик (суммы, средние значения, тренды) за различные временные периоды
- 🔔 **Система оповещений**: Обнаружение аномалий и отправка уведомлений при превышении пороговых значений
- 💾 **Хранение данных**: Интеграция с Apache Cassandra для долгосрочного хранения исторических данных
- 🔁 **Отказоустойчивость**: Механизм автоматического восстановления с экспоненциальной задержкой
- 🌐 **HTTP интеграция**: Отправка обработанных данных во внешние системы через REST API
- 📬 **JMS интеграция**: Публикация сообщений в Oracle AQ

## 🏗️ Архитектура

```
Kafka Topic → Consumer → Stream Processing → Cassandra Query → Aggregation → Output
                              ↓
                      [Enrichment & Analytics]
                              ↓
                   ┌──────────┴──────────┐
                   ↓                     ↓
              JMS Queue            Kafka Topic
                   ↓                     ↓
            Oracle AQ          Downstream Systems
```

### Компоненты системы

- **Kafka Consumer**: Подписка на топики с транзакционными данными (Avro формат)
- **Stream Processing**: Реактивная обработка потока с использованием Akka Streams
- **Cassandra Integration**: Запросы к базе данных для получения исторических данных
- **Aggregation Engine**: Расчет метрик по различным временным окнам
- **Multi-Output**: Параллельная отправка в JMS и Kafka

## 🛠️ Технологический стек

### Core
- **Scala** 2.13
- **Akka** 2.6+ (Actor System, Streams)
- **Akka HTTP** - HTTP клиент и сервер

### Data Processing
- **Apache Kafka** - брокер сообщений
- **Kafka Streams** - потоковая обработка
- **Avro** - сериализация данных (Avro4s)

### Databases & Messaging
- **Apache Cassandra** - хранилище данных
- **Oracle AQ** (JMS) - очередь сообщений
- **Alpakka Cassandra** - коннектор для Akka Streams
- **Alpakka JMS** - JMS интеграция

### Configuration & Utilities
- **Typesafe Config** - управление конфигурацией
- **SLF4J / Logback** - логирование
- **Spray JSON** - JSON сериализация
- **Lift JSON** - работа с JSON

## 📦 Структура проекта

```
com.github.magkairatov/
├── Entry.scala                    # Точка входа приложения
├── Kafka_Flow.scala               # Базовый трейт для Kafka потоков
├── Kafka_Flow_000.scala           # Абстрактный класс с общими настройками
├── Kafka_Flow_001.scala           # Основная бизнес-логика обработки
├── Kafka_Streams_Core.scala       # Конфигурация Kafka Producer/Consumer
├── Cassandra_Session.scala        # Singleton для подключения к Cassandra
└── Flow_Supervision.scala         # Обработка ошибок и стратегии восстановления
```

## 🔑 Ключевые особенности реализации

### 1. Реактивная обработка потока

```scala
// Использование RestartSource для автоматического восстановления
RestartSource.withBackoff(backoffSettings) { () =>
  Consumer.committableSource(kafkaConsumerAvroDeSettings, 
    Subscriptions.topics("table_country_rule_0"))
}
```

### 2. Многопоточная обработка с GraphDSL

```scala
// Broadcast для параллельной отправки в несколько sink-ов
val bcast = builder.add(Broadcast[epid](2))
source ~> flow ~> bcast.in
bcast.out(0) ~> flow1 ~> jmsSink()    // JMS
bcast.out(1) ~> flow2 ~> producer     // Kafka
```

### 3. Расчет аналитических метрик

- **Текущий месяц**: суммы дебетов/кредитов, средние значения
- **Предыдущий месяц**: исторические данные для сравнения
- **2 недели**: скользящее среднее для выявления трендов
- **Детекция аномалий**: превышение порога в 10% от среднего

### 4. Отказоустойчивость

```scala
// Стратегия supervision с автоматическим перезапуском
def globalSupervisorException: Supervision.Decider = {
  case ex: Exception =>
    log.error(s"Error in stream: ${ex.getMessage}")
    scheduleRestart
    Supervision.Stop
}
```

### 5. Интеграция с Cassandra

```scala
// Асинхронные запросы к Cassandra в потоке
CassandraSource(
  s"SELECT pdt, d_sum, c_sum FROM raw_trn.country_rule 
   WHERE tcount=? limit 5", 
  accountNumber
)
```

## ⚙️ Конфигурация

Приложение использует HOCON конфигурацию (application.conf):

```hocon
application {
  name = "kafka-stream-processor"
  version = "1.0.0"
  cluster-name = "production"
}

kafka {
  groupid = "stream-processor-group"
}

schema-registry {
  url = "http://localhost:8081"
}

oracledb {
  tns = "jdbc:oracle:thin:@//host:port/service"
  user = "username"
  pass = "password"
  jmsdnq = "QUEUE_NAME"
}
```

## 🚀 Запуск приложения

### Требования

- Java 11+
- Apache Kafka 2.8+
- Apache Cassandra 3.11+
- Oracle Database (для JMS)

## 📊 Модель данных

### Входящие данные (epd)

```scala
case class epd(
  TCOUNT: String,      // Код страны
  PDT: String,         // Дата операции
  D_SUM: Double,       // Сумма дебетов
  C_SUM: Double,       // Сумма кредитов
  D_CNT: Int,          // Количество дебетов
  C_CNT: Int,          // Количество кредитов
  STAMP: Long,         // Временная метка
  AM: Double,          // Сумма
  TAM: Double,         // Общая сумма
  TCUR: String         // Валюта
)
```

### Обогащенные данные (epid)

Включает все поля из `epd` плюс:
- Агрегаты за месяц
- Сравнение с предыдущим месяцем
- Статистика за 2 недели
- Исторические записи

### Выходные данные (rwk)

Расширенная модель с Optional полями и флагами алертов.

## 🔍 Мониторинг и логирование

- **Структурированное логирование** с использованием SLF4J
- **Метрики обработки** встроены в потоки
- **Обработка ошибок** с детальным стек-трейсом
- **Graceful shutdown** с корректным завершением всех потоков

## 📈 Производительность

- Обработка **1000+ сообщений/сек**
- Низкая латентность end-to-end **< 100ms**
- Backpressure механизм для контроля нагрузки
- Параллельная обработка с настраиваемым параллелизмом
