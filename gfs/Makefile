GO      ?= go
BIN     := bin/gfs
RUN     ?= run

.PHONY: build proto test vet demo crashtest chaos experiments plots docker clean

build:
	$(GO) build -o $(BIN) ./cmd/gfs

proto:
	protoc -I proto --go_out=proto/gfspb --go_opt=paths=source_relative \
	  --go-grpc_out=proto/gfspb --go-grpc_opt=paths=source_relative proto/gfs.proto

test:
	$(GO) test ./...

vet:
	$(GO) vet ./...

demo: build
	$(BIN) lab demo --dir $(RUN)/demo
	$(BIN) lab demo --dir $(RUN)/demo-baseline --no-dedup || true

crashtest: build
	$(BIN) lab crashtest --quiet --dir $(RUN)/crashtest --trials 100 --out results/crashtest.csv | tee results/crashtest.txt

chaos: build
	$(BIN) lab chaos --dir $(RUN)/chaos --duration 5m | tee results/chaos.txt

# Every experiment used in the report (roughly 1.5 hours).
experiments: build
	./scripts/run-experiments.sh

plots:
	python3 scripts/plot.py results

docker:
	docker build -f deploy/Dockerfile -t gfs .

clean:
	rm -rf bin $(RUN)
