package config

import (
	"os"
	"strings"
)

type Config struct {
	KafkaBrokers []string
	KafkaTopic   string

	MinIOEndpoint  string
	MinIOAccessKey string
	MinIOSecretKey string
	MinIOBucket    string
	MinIOUseSSL    bool

	InfluxDBURL    string
	InfluxDBToken  string
	InfluxDBOrg    string
	InfluxDBBucket string

	ServerHost string
	ServerPort string
}

func Load() *Config {
	return &Config{
		KafkaBrokers: getEnvSlice("KAFKA_BROKERS", "localhost:29092"),
		KafkaTopic:   getEnv("KAFKA_TOPIC", "pulsar-tasks"),

		MinIOEndpoint:  getEnv("MINIO_ENDPOINT", "localhost:9000"),
		MinIOAccessKey: getEnv("MINIO_ACCESS_KEY", "pulsaradmin"),
		MinIOSecretKey: getEnv("MINIO_SECRET_KEY", "pulsaradmin123"),
		MinIOBucket:    getEnv("MINIO_BUCKET", "pulsar-data"),
		MinIOUseSSL:    getEnvBool("MINIO_USE_SSL", false),

		InfluxDBURL:    getEnv("INFLUXDB_URL", "http://localhost:8086"),
		InfluxDBToken:  getEnv("INFLUXDB_TOKEN", "pulsar-super-token"),
		InfluxDBOrg:    getEnv("INFLUXDB_ORG", "pulsar-org"),
		InfluxDBBucket: getEnv("INFLUXDB_BUCKET", "pulsar-features"),

		ServerHost: getEnv("SERVER_HOST", "0.0.0.0"),
		ServerPort: getEnv("SERVER_PORT", "8000"),
	}
}

func getEnv(key, fallback string) string {
	if value, exists := os.LookupEnv(key); exists {
		return value
	}
	return fallback
}

func getEnvBool(key string, fallback bool) bool {
	if value, exists := os.LookupEnv(key); exists {
		return strings.ToLower(value) == "true"
	}
	return fallback
}

func getEnvSlice(key, fallback string) []string {
	if value, exists := os.LookupEnv(key); exists {
		return strings.Split(value, ",")
	}
	return strings.Split(fallback, ",")
}
