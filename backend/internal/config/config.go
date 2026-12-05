package config

import "os"

type Config struct {
	AppAddr string
	PostgresHost string
	PostgresPort string
	PostgresDB string
	PostgresUser string
	PostgresPassword string
	RedisAddr string
	KafkaBrokers string
	KafkaTopic string
	KafkaConsumerGroup string
	KafkaPartitions string
}

func env(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}

func Load() Config {
	return Config{
		AppAddr: env("APP_ADDR", ":8000"),
		PostgresHost: env("POSTGRES_HOST", "localhost"),
		PostgresPort: env("POSTGRES_PORT", "5432"),
		PostgresDB: env("POSTGRES_DB", "livescores"),
		PostgresUser: env("POSTGRES_USER", "app_user"),
		PostgresPassword: os.Getenv("POSTGRES_PASSWORD"),
		RedisAddr: env("REDIS_ADDR", "localhost:6379"),
		KafkaBrokers: env("KAFKA_BROKERS", "localhost:9092"),
		KafkaTopic: env("KAFKA_TOPIC", "match_updates"),
		KafkaConsumerGroup: env("KAFKA_CONSUMER_GROUP", "score-consumer"),
		KafkaPartitions: env("KAFKA_PARTITIONS", "12"),
	}
}
