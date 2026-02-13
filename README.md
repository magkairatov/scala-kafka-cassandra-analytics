# Микросервис 018 для мониторинга переводам по странам

 узлы работы с системами потоковой аналитики
 - Узлы потоковой обработки данных по транзакциям
 - REST API для внешних систем
 - Websocket API для подключения внешних систем

## Компиляция
```
sbt compile
```

## Компиляция с публикацией в локальный репозиторий
```
sbt docker:publishLocal
```

## Перенос в репозиторий altyn-i
```
docker tag altynml/altyn-bi-msv-011:latest registry.altyn-i.kz/big-data/big-data/altyn-bi-msv-011:latest
docker push registry.altyn-i.kz/big-data/big-data/altyn-bi-msv-011:latest
```
Для компиляции с последующим переносом в бой нужно явно указывать версию 
```
docker tag altynml/altyn-bi-msv-011:0.0.1 registry.altyn-i.kz/big-data/big-data/altyn-bi-msv-011:0.0.1
docker push registry.altyn-i.kz/big-data/big-data/altyn-bi-msv-011:0.0.1
```

## Запуск
```
docker-compose up -d
```

## Остановка
```
docker-compose down
```

## Логи
Все исполняемые контейнеры отправляют логи в Kafka
Для их просмотра необходимо из читать из Kafka напрямую например так:
```
ssh zookeep
kafka-console-consumer.sh --bootstrap-server tbroker1.hsbk.nb:9092,tbroker2.hsbk.nb:9092,tbroker3.hsbk.nb:9092 --topic altyn_bi_011_logs
```

## Перенос в бой
1. Собрать образ
2. Установить метку (docker tag)
3. Опубликовать проект в Docker репозитории altyn-i
4. На машине, на которой будет запуск в файлу docker-compose.yml прописать нужный образ, который был помечен docker tag.
5. Выполнить команды:
```shell script
docker-compose stop
docker-compose rm -f
docker-compose pull
docker-compose -f docker-compose.yml up -d
```

Ошибки

[spark@ala115014 altyn-bi-018]$ docker-compose -f docker-compose.yml up -d
Creating network "altyn-bi-018_cluster-network" with the default driver
Creating node3 ... error
Creating seed  ... 
Creating node2 ... 
Creating node1 ... 
Creating seed  ... error
ERROR: for node3  Cannot create container for service node3: Conflict. The container name "/node3" is already in use by container "58729d04edb907b2c23604485c3ae255bfee3ce771ebac73630068b50c369a5e". You have to remove (or rename) that container to be able to reuse that name.

Creating node2 ... error
698f6dd". You have to remove (or rename) that container to be able to reuse that name.

ERROR: for node2  Cannot create container for service node2: Conflict. The container name "/node2" is already in use by container "7a7515d3dc7a68b21d16a94815a90ca05b043aa2ceca10ceda5f3cCreating node1 ... error

ERROR: for node1  Cannot create container for service node1: Conflict. The container name "/node1" is already in use by container "822e4f1b180a7f8108ccf7f0a66ddd11db267a6da676ad56a66d9e435d46b9d9". You have to remove (or rename) that container to be able to reuse that name.

ERROR: for node3  Cannot create container for service node3: Conflict. The container name "/node3" is already in use by container "58729d04edb907b2c23604485c3ae255bfee3ce771ebac73630068b50c369a5e". You have to remove (or rename) that container to be able to reuse that name.

ERROR: for seed  Cannot create container for service seed: Conflict. The container name "/seed" is already in use by container "0b459b5cbe03c925f05b905f8fcdaa635292cf474b79e9e6de553f241698f6dd". You have to remove (or rename) that container to be able to reuse that name.

ERROR: for node2  Cannot create container for service node2: Conflict. The container name "/node2" is already in use by container "7a7515d3dc7a68b21d16a94815a90ca05b043aa2ceca10ceda5f3c9f7f47386e". You have to remove (or rename) that container to be able to reuse that name.

ERROR: for node1  Cannot create container for service node1: Conflict. The container name "/node1" is already in use by container "822e4f1b180a7f8108ccf7f0a66ddd11db267a6da676ad56a66d9e435d46b9d9". You have to remove (or rename) that container to be able to reuse that name