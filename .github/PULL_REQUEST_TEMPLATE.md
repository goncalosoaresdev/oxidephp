## Summary

<!-- Describe what this PR changes and why. -->

## Type of Change

- [ ] Bug fix (non-breaking change that fixes an issue)
- [ ] New feature (non-breaking change that adds functionality)
- [ ] Performance optimization
- [ ] Breaking change (fix or feature that would cause existing behavior to change)
- [ ] Documentation / CI / tooling

## Verification

- [ ] `bash -n scripts/*.sh` passes
- [ ] `php -l` passes on modified PHP workers
- [ ] Blood checks and unit tests (`docker build --target test`, see `CONTRIBUTING.md`) pass
- [ ] Integration checks (`scripts/verify-matrix.sh`) pass

## Checklist

- [ ] Added or updated tests covering the change
- [ ] Updated `README.md` / `CHANGELOG.md` if behavior or configuration changed
- [ ] No secrets or `.env` files committed
