#!/bin/bash
# Architecture validation script — ensures each arch passes tests before manifest push
# Fix for Issue #865

TARGETARCH="${1:-unknown}"

echo "=== Architecture Validation ==="
echo "Target: $TARGETARCH"
echo "Kernel: $(uname -m)"

# Validate known architectures
case "$TARGETARCH" in
  amd64|arm64)
    echo "✅ $TARGETARCH is a supported architecture"
    ;;
  *)
    echo "❌ $TARGETARCH is not supported. Use amd64 or arm64."
    exit 1
    ;;
esac

# Run architecture-specific tests
echo "Running smoke test..."
python3 -c "
import platform, sys
arch = platform.machine()
expected = {'amd64': 'x86_64', 'arm64': 'aarch64'}.get('$TARGETARCH', '')
if arch != expected:
    print(f'Mismatch: built={expected} running={arch}')
    sys.exit(1)
print(f'✅ Architecture matches: {arch}')
"

echo "✅ Validation complete for $TARGETARCH"
