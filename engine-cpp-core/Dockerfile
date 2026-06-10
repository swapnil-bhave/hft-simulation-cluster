# Stage 1: Native GCC Compiler Workspace Environment
FROM ubuntu:22.04 AS build-env
ENV DEBIAN_FRONTEND=noninteractive

RUN apt-get update && apt-get install -y \
    build-essential \
    cmake \
    librdkafka-dev \
    git \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /build
COPY . .

RUN g++ -O3 -std=c++20 src/main.cpp -Iinclude -lrdkafka++ -lrdkafka -o engine-cpp-core

# Stage 2: Clean, Optimized Runtime Core Environment
FROM ubuntu:22.04
RUN apt-get update && apt-get install -y \
    librdkafka++1 \
    librdkafka1 \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /app
COPY --from=build-env /build/engine-cpp-core .

EXPOSE 9999
ENTRYPOINT ["./engine-cpp-core"]

