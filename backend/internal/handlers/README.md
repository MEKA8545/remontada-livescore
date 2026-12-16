# API Handlers & Setup (Issue #2)

This package contains the HTTP handlers for the Live Score API, wired to work with mocks for independent development.

## 🚀 How to Run the Mock Server
To start the API locally using the `MockRepository` and `MockCache` (no database or Kafka required):
```bash
cd backend
go run cmd/api/main.go