.PHONY: build test race vet bench pipeline clean

build:
	mkdir -p bin
	go build -buildvcs=false -o bin/fstore-lake ./cmd/fstore-lake
	go build -buildvcs=false -o bin/flsql ./cmd/flsql

vet:
	go vet ./...

test:
	go test -count=1 ./...

race:
	go test -race -count=1 ./...

bench:
	go test -run=^$$ -bench=. -benchmem ./internal/...

pipeline:
	bash scripts/run_pipeline.sh

clean:
	rm -rf bin
