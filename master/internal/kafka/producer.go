package kafka

import (
	"encoding/json"
	"pulsar-master/internal/config"
	"pulsar-master/internal/models"
	"time"

	"github.com/IBM/sarama"
	"go.uber.org/zap"
)

type Producer struct {
	producer sarama.SyncProducer
	topic    string
	logger   *zap.Logger
}

func NewProducer(cfg *config.Config, logger *zap.Logger) (*Producer, error) {
	config := sarama.NewConfig()
	config.Version = sarama.V3_6_0_0

	config.Producer.Return.Successes = true
	config.Producer.RequiredAcks = sarama.WaitForAll
	config.Producer.Retry.Max = 10
	config.Producer.Retry.Backoff = 100 * time.Millisecond
	config.Producer.Retry.BackoffFunc = func(retries, maxRetries int) time.Duration {
		return time.Duration(50*(1<<uint(retries))) * time.Millisecond
	}

	config.Producer.Partitioner = sarama.NewHashPartitioner
	config.Producer.MaxMessageBytes = 100 * 1024 * 1024
	config.Producer.Compression = sarama.CompressionSnappy

	config.Net.MaxOpenRequests = 1
	config.Net.DialTimeout = 30 * time.Second
	config.Net.ReadTimeout = 30 * time.Second
	config.Net.WriteTimeout = 30 * time.Second

	config.Metadata.Retry.Max = 5
	config.Metadata.Retry.Backoff = 250 * time.Millisecond
	config.Metadata.Full = true
	config.Metadata.RefreshFrequency = 5 * time.Minute

	producer, err := sarama.NewSyncProducer(cfg.KafkaBrokers, config)
	if err != nil {
		return nil, err
	}

	return &Producer{
		producer: producer,
		topic:    cfg.KafkaTopic,
		logger:   logger,
	}, nil
}

func (p *Producer) PublishTask(msg *models.KafkaTaskMessage) error {
	payload, err := json.Marshal(msg)
	if err != nil {
		return err
	}

	kafkaMsg := &sarama.ProducerMessage{
		Topic: p.topic,
		Key:   sarama.StringEncoder(msg.TaskID),
		Value: sarama.ByteEncoder(payload),
	}

	partition, offset, err := p.producer.SendMessage(kafkaMsg)
	if err != nil {
		p.logger.Error("Failed to send task message",
			zap.String("task_id", msg.TaskID),
			zap.Error(err),
		)
		return err
	}

	p.logger.Info("Task message published",
		zap.String("task_id", msg.TaskID),
		zap.Int32("partition", partition),
		zap.Int64("offset", offset),
	)

	return nil
}

func (p *Producer) Close() error {
	return p.producer.Close()
}
