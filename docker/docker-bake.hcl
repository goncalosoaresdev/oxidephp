# CI build: unit tests and the runtime image in one go, sharing a cached toolchain.
#   PHP_VERSION=8.4 docker buildx bake -f docker/docker-bake.hcl
variable "PHP_VERSION" { default = "8.4" }
variable "ENABLE_PGO" { default = "0" }
variable "CACHE_FROM" { default = "" }

group "default" { targets = ["test", "runtime"] }

target "_common" {
  context    = "."
  dockerfile = "docker/Dockerfile.runtime"
  args       = { PHP_VERSION = PHP_VERSION, ENABLE_PGO = ENABLE_PGO }
  cache-from = CACHE_FROM == "" ? [] : ["type=registry,ref=${CACHE_FROM}"]
}

target "test" {
  inherits = ["_common"]
  target   = "test"
  output   = ["type=cacheonly"]
}

target "runtime" {
  inherits = ["_common"]
  target   = "runtime"
  tags     = ["oxidephp:php${PHP_VERSION}"]
  output   = ["type=docker"]
}
