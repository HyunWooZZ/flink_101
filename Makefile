K3D_VERSION := v5.9.0

.PHONY: tools up down status operator lakehouse stop clean-images flink-sql build test

## tools: install k3d if missing (kubectl comes with the dev container)
tools:
	@command -v k3d >/dev/null || { \
	  curl -sSfL --retry 6 --retry-all-errors -o /tmp/install-k3d.sh https://raw.githubusercontent.com/k3d-io/k3d/$(K3D_VERSION)/install.sh \
	  && for try in 1 2 3; do TAG=$(K3D_VERSION) bash /tmp/install-k3d.sh && break; sleep 10; done; }
	@command -v k3d >/dev/null || { echo "k3d could not be installed; try again in a minute" >&2; exit 1; }

## up: create the lab: k3s with Flink, Kafka, and object storage
up: tools
	scripts/cluster.sh up

## down: delete the lab and all its data
down:
	scripts/cluster.sh down

## status: show the lab's pods
status:
	scripts/cluster.sh status

## operator: install the Flink Kubernetes Operator (L12 does it on its own)
operator:
	scripts/cluster.sh start operator

## lakehouse: start PostgreSQL and the Iceberg catalog, and give Flink CDC and Iceberg (L11)
lakehouse:
	scripts/cluster.sh start lakehouse

## stop: stop a component to free its memory: make stop C=lakehouse (or operator)
stop:
	scripts/cluster.sh stop $(C)

## clean-images: delete the images the lab built (after make down)
clean-images:
	scripts/cluster.sh clean-images

## flink-sql: open Flink's SQL client in the lab, with the Kafka connector
flink-sql:
	./gradlew --quiet :java:sqlrunner:jar
	kubectl -n flink exec -i deploy/flink-jobmanager -- sh -c 'cat > /tmp/sqlrunner.jar' < java/sqlrunner/build/libs/sqlrunner.jar
	kubectl -n flink exec -it deploy/flink-jobmanager -- bin/sql-client.sh -j /tmp/sqlrunner.jar

## build: build quest and loggen into bin/, and every job (this also
## downloads their dependencies, so the first quest starts fast)
build:
	go build -o bin/quest ./cmd/quest
	go build -o bin/loggen ./cmd/loggen
	./gradlew --quiet assemble testClasses

## test: run a level's unit tests without the lab: make test L=L5
test:
	./gradlew --console=plain $$(for f in levels/$(L)-*/*/build.gradle.kts; do d=$$(dirname $$f); echo :levels:$$(basename $$(dirname $$d)):$$(basename $$d):test; done)
