# The ledger test as an image, so it can run next to the stack on any Docker host. See chaos.sh.
FROM maven:3.9-eclipse-temurin-21 AS build
COPY . /repo
RUN mvn -q -B -f /repo/load-testing/custom-client package

FROM eclipse-temurin:21-jre
RUN apt-get update -qq && apt-get install -y -qq python3 gawk >/dev/null
COPY --from=docker:29-cli /usr/local/bin/docker /usr/local/bin/
COPY --from=docker:29-cli /usr/local/libexec/docker/cli-plugins /usr/local/libexec/docker/cli-plugins
COPY --from=build /repo /repo
WORKDIR /repo/load-testing
