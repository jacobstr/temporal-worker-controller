# Health Check Debug Tool

This tool tests the gRPC health check endpoint manually to debug authentication issues.

## Usage

1. Get your API key from the secret:
   ```bash
   kubectl get secret hobbes-adminrole-temporal-eap -n temporal-demo-python-worker -o jsonpath='{.data.key}' | base64 -d
   ```

2. Update the `apiKey` variable in `health_check.go` with the actual key

3. Run the tests:
   ```bash
   cd debug
   go mod tidy
   go run health_check.go
   ```

## What it tests

- **Test 1**: Health check without authentication (should fail if auth required)
- **Test 2**: Health check with API key authentication
- **Test 3**: Health check with service name "temporal-frontend"

This will help determine if the issue is:
- Health check requires no auth (Test 1 succeeds)
- Health check requires API key but our implementation is wrong (Test 2 fails)
- Health check requires specific service name (Test 3 succeeds)
