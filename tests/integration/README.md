# Integration tests
Start with one created match -> event ingestion -> Kafka -> Redis -> score/timeline -> PostgreSQL. Test old/duplicate events and restart/cache miss, partial batch rejection, health failures, and live GUI updates. Use fixtures and official tools when available. Each owner contributes real tests; run together early.
