# Security Policy

## Supported Versions

Security fixes are applied to the `main` branch and the latest minor release series across all officially supported PHP runtimes (`8.2`, `8.3`, `8.4`, `8.5`, `8.6`).

| Version | Supported |
|---|---|
| `main` / latest `0.x` | Yes |

## Reporting a Vulnerability

**Please do not report security vulnerabilities through public GitHub issues, discussions, or pull requests.**

Instead, please use GitHub's private vulnerability reporting feature:

- Go to the **Security** tab of `goncalosoaresdev/rust-php-runtime` and click **"Report a vulnerability"** (GitHub Private Vulnerability Reporting).

Please include as much of the following as possible:

- A clear description of the vulnerability and its potential impact (e.g., request smuggling, cache poisoning, path traversal, memory safety / C SAPI crash, cross-request state leak).
- Steps to reproduce or a minimal proof of concept.
- Affected PHP version, worker mode (`laravel-worker.php`, `laravel-async-worker.php`, or custom), and relevant `RUNTIME_*` environment variables.

## Disclosure Process

- We aim to acknowledge private reports within **72 hours**.
- Once validated, we will develop and test a fix privately, coordinate a release tag, and publish a GitHub Security Advisory crediting the reporter (unless anonymity is requested).
