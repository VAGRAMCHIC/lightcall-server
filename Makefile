.PHONY: run build tidy clean

run:
	go run ./cmd/server -addr :8080

build:
	go build -o bin/lighicall-server ./cmd/server

tidy:
	go mod tidy

clean:
	rm -rf bin
