# Copyright 2026 Google LLC
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

IMAGE ?= localhost:5001/ax-factory-runner:dev
BASE_IMAGE ?= debian:bookworm-20260713
NODE_IMAGE ?= node:22-bookworm-slim
GEMINI_CLI_VERSION ?= latest
FACTORY_DIR ?= ../gemini-for-kubernetes-development/factory

.PHONY: build build-linux build-factory image push-image test test-e2e fmt vet

build:
	@mkdir -p bin
	go build -o bin/ax-sandbox-controller ./cmd/ax-sandbox-controller
	CGO_ENABLED=0 GOOS=linux GOARCH=amd64 go build -trimpath -ldflags="-s -w" -o bin/ax-factory-runner ./cmd/ax-factory-runner

build-linux:
	@mkdir -p bin
	CGO_ENABLED=0 GOOS=linux GOARCH=amd64 go build -trimpath -ldflags="-s -w" -o bin/ax-factory-runner ./cmd/ax-factory-runner

build-factory:
	@mkdir -p bin
	cd $(FACTORY_DIR) && CGO_ENABLED=0 GOOS=linux GOARCH=amd64 go build -trimpath -ldflags="-s -w" -o $(CURDIR)/bin/factory .

image: build-linux build-factory
	docker build \
		--build-arg BASE_IMAGE=$(BASE_IMAGE) \
		--build-arg NODE_IMAGE=$(NODE_IMAGE) \
		--build-arg GEMINI_CLI_VERSION=$(GEMINI_CLI_VERSION) \
		-f Dockerfile.factory-ax -t $(IMAGE) .

push-image: image
	docker push $(IMAGE)

test:
	go test -v -race ./...

test-e2e:
	./scripts/run-e2e.sh

fmt:
	gofmt -s -w .

vet:
	go vet ./...
