package main

import (
	"context"
	"fmt"
	"os"
	"pulsar-master/internal/api"
	"pulsar-master/internal/config"
	"pulsar-master/internal/influxdb"
	"pulsar-master/internal/kafka"
	"pulsar-master/internal/minio"
	"pulsar-master/internal/task"

	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"
)

func main() {
	logger, _ := zap.Config{
		Encoding:    "json",
		Level:       zap.NewAtomicLevelAt(zapcore.InfoLevel),
		OutputPaths: []string{"stdout"},
		EncoderConfig: zapcore.EncoderConfig{
			TimeKey:        "time",
			LevelKey:       "level",
			NameKey:        "logger",
			CallerKey:      "caller",
			MessageKey:     "msg",
			StacktraceKey:  "stacktrace",
			LineEnding:     zapcore.DefaultLineEnding,
			EncodeLevel:    zapcore.LowercaseLevelEncoder,
			EncodeTime:     zapcore.ISO8601TimeEncoder,
			EncodeDuration: zapcore.SecondsDurationEncoder,
			EncodeCaller:   zapcore.ShortCallerEncoder,
		},
	}.Build()
	defer logger.Sync()

	cfg := config.Load()
	logger.Info("Configuration loaded",
		zap.Strings("kafka_brokers", cfg.KafkaBrokers),
		zap.String("minio_endpoint", cfg.MinIOEndpoint),
		zap.String("influxdb_url", cfg.InfluxDBURL),
	)

	minioCli, err := minio.NewClient(cfg, logger)
	if err != nil {
		logger.Fatal("Failed to create MinIO client", zap.Error(err))
	}
	logger.Info("MinIO client connected")

	kafkaProd, err := kafka.NewProducer(cfg, logger)
	if err != nil {
		logger.Fatal("Failed to create Kafka producer", zap.Error(err))
	}
	defer kafkaProd.Close()
	logger.Info("Kafka producer connected")

	influxCli, err := influxdb.NewClient(cfg, logger)
	if err != nil {
		logger.Fatal("Failed to create InfluxDB client", zap.Error(err))
	}
	defer influxCli.Close()
	logger.Info("InfluxDB client connected")

	taskMgr := task.NewManager(cfg, kafkaProd, minioCli, influxCli, logger)
	handler := api.NewHandler(taskMgr, logger)

	staticPath := os.Getenv("STATIC_FILE_PATH")
	if staticPath == "" {
		staticPath = "./web/static"
	}
	router := api.SetupRouter(handler, staticPath)

	addr := fmt.Sprintf("%s:%s", cfg.ServerHost, cfg.ServerPort)
	logger.Info("Starting server", zap.String("address", addr))

	if err := router.Run(addr); err != nil {
		logger.Fatal("Failed to start server", zap.Error(err))
	}
}
