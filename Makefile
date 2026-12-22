.PHONY: up topic producer consumer totals watch groups test dashboard down reset

KAFKA := docker compose exec -T kafka /opt/kafka/bin
TOTALS_SQL := SELECT town, product, count(*) AS orders, sum(qty * unit_price) AS revenue FROM orders GROUP BY town, product ORDER BY revenue DESC

up:
	docker compose up -d --wait

topic:
	$(KAFKA)/kafka-topics.sh --bootstrap-server localhost:9092 --create --if-not-exists --topic orders --partitions 3
	$(KAFKA)/kafka-topics.sh --bootstrap-server localhost:9092 --create --if-not-exists --topic orders-dlq --partitions 1

producer:
	python3 producer.py

consumer:
	python3 consumer.py

totals:
	docker compose exec -T postgres psql -U postgres -d orders -c "$(TOTALS_SQL);"

watch:
	printf '%s\n' "$(TOTALS_SQL);" '\watch 2' | docker compose exec -T postgres psql -U postgres -d orders

groups:
	$(KAFKA)/kafka-consumer-groups.sh --bootstrap-server localhost:9092 --describe --group order-tracker

test:
	python3 -m pytest -q

dashboard:
	streamlit run dashboard.py

down:
	docker compose down

reset:
	docker compose down -v
