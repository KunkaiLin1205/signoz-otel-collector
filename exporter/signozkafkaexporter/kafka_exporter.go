// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

package signozkafkaexporter // import "github.com/open-telemetry/opentelemetry-collector-contrib/exporter/kafkaexporter"

import (
	"context"
	"errors"
	"fmt"

	"github.com/Shopify/sarama"
	"go.opentelemetry.io/collector/client"
	"go.opentelemetry.io/collector/consumer/consumererror"
	"go.opentelemetry.io/collector/exporter"
	"go.opentelemetry.io/collector/pdata/pcommon"
	"go.opentelemetry.io/collector/pdata/plog"
	"go.opentelemetry.io/collector/pdata/pmetric"
	"go.opentelemetry.io/collector/pdata/ptrace"
	"go.uber.org/zap"
)

var errUnrecognizedEncoding = fmt.Errorf("unrecognized encoding")

// kafkaTracesProducer uses sarama to produce trace messages to Kafka.
type kafkaTracesProducer struct {
	producer  sarama.SyncProducer
	topic     string
	marshaler TracesMarshaler
	logger    *zap.Logger
}

type kafkaErrors struct {
	count int
	err   string
}

func (ke kafkaErrors) Error() string {
	return fmt.Sprintf("Failed to deliver %d messages due to %s", ke.count, ke.err)
}

func (e *kafkaTracesProducer) tracesPusher(ctx context.Context, td ptrace.Traces) error {
	kafkaTopicPrefix := getKafkaTopicPrefixFromClientMetadata(client.FromContext(ctx).Metadata)

	kafkaTopic := fmt.Sprintf("%s_traces", kafkaTopicPrefix)
	messages, err := e.marshaler.Marshal(td, kafkaTopic)
	if err != nil {
		if e.logger != nil {
			e.logger.Error("Failed to marshal traces", zap.String("topic", kafkaTopic), zap.Error(err))
		}
		return consumererror.NewPermanent(err)
	}

	if e.logger != nil {
		e.logger.Debug("Sending traces to Kafka",
			zap.String("topic", kafkaTopic),
			zap.Int("messageCount", len(messages)),
			zap.Int("spanCount", td.SpanCount()))
	}

	err = e.producer.SendMessages(messages)
	if err != nil {
		var prodErr sarama.ProducerErrors
		if errors.As(err, &prodErr) {
			if len(prodErr) > 0 {
				if e.logger != nil {
					e.logger.Error("Failed to deliver traces",
						zap.String("topic", kafkaTopic),
						zap.Int("failedCount", len(prodErr)),
						zap.Int("spanCount", td.SpanCount()),
						zap.String("error", prodErr[0].Err.Error()))
				}
				return kafkaErrors{len(prodErr), prodErr[0].Err.Error()}
			}
		}
		if e.logger != nil {
			e.logger.Error("Failed to send traces", zap.String("topic", kafkaTopic), zap.Error(err))
		}
		return err
	}

	if e.logger != nil {
		e.logger.Debug("Successfully sent traces to Kafka",
			zap.String("topic", kafkaTopic),
			zap.Int("messageCount", len(messages)),
			zap.Int("spanCount", td.SpanCount()))
	}

	return nil
}

func (e *kafkaTracesProducer) Close(context.Context) error {
	return e.producer.Close()
}

// kafkaMetricsProducer uses sarama to produce metrics messages to kafka
type kafkaMetricsProducer struct {
	producer  sarama.SyncProducer
	topic     string
	marshaler MetricsMarshaler
	logger    *zap.Logger
}

func (e *kafkaMetricsProducer) metricsDataPusher(ctx context.Context, md pmetric.Metrics) error {
	kafkaTopicPrefix := getKafkaTopicPrefixFromClientMetadata(client.FromContext(ctx).Metadata)

	kafkaTopic := fmt.Sprintf("%s_metrics", kafkaTopicPrefix)
	messages, err := e.marshaler.Marshal(md, kafkaTopic)
	if err != nil {
		if e.logger != nil {
			e.logger.Error("Failed to marshal metrics", zap.String("topic", kafkaTopic), zap.Error(err))
		}
		return consumererror.NewPermanent(err)
	}

	if e.logger != nil {
		e.logger.Debug("Sending metrics to Kafka",
			zap.String("topic", kafkaTopic),
			zap.Int("messageCount", len(messages)),
			zap.Int("metricCount", md.MetricCount()))
	}

	err = e.producer.SendMessages(messages)
	if err != nil {
		var prodErr sarama.ProducerErrors
		if errors.As(err, &prodErr) {
			if len(prodErr) > 0 {
				if e.logger != nil {
					e.logger.Error("Failed to deliver metrics",
						zap.String("topic", kafkaTopic),
						zap.Int("failedCount", len(prodErr)),
						zap.Int("metricCount", md.MetricCount()),
						zap.String("error", prodErr[0].Err.Error()))
				}
				return kafkaErrors{len(prodErr), prodErr[0].Err.Error()}
			}
		}
		if e.logger != nil {
			e.logger.Error("Failed to send metrics", zap.String("topic", kafkaTopic), zap.Error(err))
		}
		return err
	}

	if e.logger != nil {
		e.logger.Debug("Successfully sent metrics to Kafka",
			zap.String("topic", kafkaTopic),
			zap.Int("messageCount", len(messages)),
			zap.Int("metricCount", md.MetricCount()))
	}

	return nil
}

func (e *kafkaMetricsProducer) Close(context.Context) error {
	return e.producer.Close()
}

// kafkaLogsProducer uses sarama to produce logs messages to kafka
type kafkaLogsProducer struct {
	producer  sarama.SyncProducer
	topic     string
	marshaler LogsMarshaler
	logger    *zap.Logger
}

func (e *kafkaLogsProducer) logsDataPusher(ctx context.Context, ld plog.Logs) error {
	e.normalizeLogData(&ld)

	var kafkaTopic string
	// If topic is configured, use it directly; otherwise, generate from client metadata
	if e.topic != "" {
		kafkaTopic = e.topic
	} else {
		kafkaTopicPrefix := getKafkaTopicPrefixFromClientMetadata(client.FromContext(ctx).Metadata)
		kafkaTopic = fmt.Sprintf("%s_logs", kafkaTopicPrefix)
	}
	messages, err := e.marshaler.Marshal(ld, kafkaTopic)
	if err != nil {
		if e.logger != nil {
			e.logger.Error("Failed to marshal logs", zap.String("topic", kafkaTopic), zap.Error(err))
		}
		return consumererror.NewPermanent(err)
	}

	if e.logger != nil {
		e.logger.Debug("Sending logs to Kafka",
			zap.String("topic", kafkaTopic),
			zap.Int("messageCount", len(messages)),
			zap.Int("logCount", ld.LogRecordCount()))
	}

	err = e.producer.SendMessages(messages)
	if err != nil {
		var prodErr sarama.ProducerErrors
		if errors.As(err, &prodErr) {
			if len(prodErr) > 0 {
				if e.logger != nil {
					e.logger.Error("Failed to deliver logs",
						zap.String("topic", kafkaTopic),
						zap.Int("failedCount", len(prodErr)),
						zap.Int("logCount", ld.LogRecordCount()),
						zap.String("error", prodErr[0].Err.Error()))
				}
				return kafkaErrors{len(prodErr), prodErr[0].Err.Error()}
			}
		}
		if e.logger != nil {
			e.logger.Error("Failed to send logs", zap.String("topic", kafkaTopic), zap.Error(err))
		}
		return err
	}

	if e.logger != nil {
		e.logger.Debug("Successfully sent logs to Kafka",
			zap.String("topic", kafkaTopic),
			zap.Int("messageCount", len(messages)),
			zap.Int("logCount", ld.LogRecordCount()))
	}

	return nil
}

func (e *kafkaLogsProducer) normalizeLogData(ld *plog.Logs) {
	for rlIdx := 0; rlIdx < ld.ResourceLogs().Len(); rlIdx++ {
		rl := ld.ResourceLogs().At(rlIdx)

		for slIdx := 0; slIdx < rl.ScopeLogs().Len(); slIdx++ {
			sl := rl.ScopeLogs().At(slIdx)

			for lrIdx := 0; lrIdx < sl.LogRecords().Len(); lrIdx++ {
				lr := sl.LogRecords().At(lrIdx)

				// log body is always expected to be string in SigNoz
				if lr.Body().Type() != pcommon.ValueTypeStr {
					var strBody string
					if lr.Body().Type() == pcommon.ValueTypeBytes {
						strBody = string(lr.Body().Bytes().AsRaw())
					} else {
						strBody = lr.Body().AsString()
					}

					lr.Body().SetStr(strBody)

				}

			}
		}
	}
}

func (e *kafkaLogsProducer) Close(context.Context) error {
	return e.producer.Close()
}

func newSaramaProducer(config Config, logger *zap.Logger) (sarama.SyncProducer, error) {
	c := sarama.NewConfig()
	// These setting are required by the sarama.SyncProducer implementation.
	c.Producer.Return.Successes = true
	c.Producer.Return.Errors = true
	c.Producer.RequiredAcks = config.Producer.RequiredAcks
	// Because sarama does not accept a Context for every message, set the Timeout here.
	c.Producer.Timeout = config.Timeout
	c.Metadata.Full = config.Metadata.Full
	c.Metadata.Retry.Max = config.Metadata.Retry.Max
	c.Metadata.Retry.Backoff = config.Metadata.Retry.Backoff
	c.Producer.MaxMessageBytes = config.Producer.MaxMessageBytes
	c.Producer.Flush.MaxMessages = config.Producer.FlushMaxMessages
	if int32(config.Producer.MaxMessageBytes) > sarama.MaxRequestSize {
		// If the user has set a MaxMessageBytes that is larger than the MaxRequestSize, then
		// set the MaxRequestSize to the MaxMessageBytes.
		// If we dont do this, then sarama will reject messages > 100MB with a packet encoding error.
		sarama.MaxRequestSize = int32(config.Producer.MaxMessageBytes)
	}

	if config.ProtocolVersion != "" {
		version, err := sarama.ParseKafkaVersion(config.ProtocolVersion)
		if err != nil {
			return nil, err
		}
		c.Version = version
	}

	if err := ConfigureAuthentication(config.Authentication, c); err != nil {
		return nil, err
	}

	// Verify TokenProvider is set if OAuth Bearer is configured
	if c.Net.SASL.Enable && c.Net.SASL.Mechanism == sarama.SASLTypeOAuth {
		if c.Net.SASL.TokenProvider == nil {
			return nil, fmt.Errorf("TokenProvider is nil for OAuth Bearer mechanism")
		}
		// Log successful TokenProvider setup for debugging
		if logger != nil {
			logger.Info("OAuth Bearer TokenProvider successfully configured",
				zap.String("mechanism", string(c.Net.SASL.Mechanism)),
				zap.Bool("sasl_enabled", c.Net.SASL.Enable),
				zap.Bool("token_provider_set", c.Net.SASL.TokenProvider != nil))
		}
	}

	compression, err := saramaProducerCompressionCodec(config.Producer.Compression)
	if err != nil {
		return nil, err
	}
	c.Producer.Compression = compression

	producer, err := sarama.NewSyncProducer(config.Brokers, c)
	if err != nil {
		if logger != nil {
			logger.Error("Failed to create Sarama SyncProducer",
				zap.Strings("brokers", config.Brokers),
				zap.Error(err),
				zap.Bool("sasl_enabled", c.Net.SASL.Enable),
				zap.String("sasl_mechanism", string(c.Net.SASL.Mechanism)))
		}
		return nil, err
	}

	if logger != nil {
		logger.Info("Sarama SyncProducer created successfully",
			zap.Strings("brokers", config.Brokers),
			zap.Bool("sasl_enabled", c.Net.SASL.Enable),
			zap.String("sasl_mechanism", string(c.Net.SASL.Mechanism)),
			zap.String("compression", config.Producer.Compression))
	}

	return producer, nil
}

func newMetricsExporter(config Config, set exporter.Settings, marshalers map[string]MetricsMarshaler) (*kafkaMetricsProducer, error) {
	marshaler := marshalers[config.Encoding]
	if marshaler == nil {
		if set.Logger != nil {
			set.Logger.Error("Unrecognized encoding for metrics exporter", zap.String("encoding", config.Encoding))
		}
		return nil, errUnrecognizedEncoding
	}

	if set.Logger != nil {
		set.Logger.Info("Creating Kafka metrics exporter",
			zap.Strings("brokers", config.Brokers),
			zap.String("topic", config.Topic),
			zap.String("encoding", config.Encoding))
	}

	producer, err := newSaramaProducer(config, set.Logger)
	if err != nil {
		if set.Logger != nil {
			set.Logger.Error("Failed to create Kafka metrics exporter", zap.Error(err))
		}
		return nil, err
	}

	exp := &kafkaMetricsProducer{
		producer:  producer,
		topic:     config.Topic,
		marshaler: marshaler,
		logger:    set.Logger,
	}

	if set.Logger != nil {
		set.Logger.Info("Kafka metrics exporter created successfully",
			zap.Strings("brokers", config.Brokers),
			zap.String("topic", config.Topic),
			zap.String("encoding", config.Encoding))
	}

	return exp, nil

}

// newTracesExporter creates Kafka exporter.
func newTracesExporter(config Config, set exporter.Settings, marshalers map[string]TracesMarshaler) (*kafkaTracesProducer, error) {
	marshaler := marshalers[config.Encoding]
	if marshaler == nil {
		if set.Logger != nil {
			set.Logger.Error("Unrecognized encoding for traces exporter", zap.String("encoding", config.Encoding))
		}
		return nil, errUnrecognizedEncoding
	}

	if set.Logger != nil {
		set.Logger.Info("Creating Kafka traces exporter",
			zap.Strings("brokers", config.Brokers),
			zap.String("topic", config.Topic),
			zap.String("encoding", config.Encoding))
	}

	producer, err := newSaramaProducer(config, set.Logger)
	if err != nil {
		if set.Logger != nil {
			set.Logger.Error("Failed to create Kafka traces exporter", zap.Error(err))
		}
		return nil, err
	}

	exp := &kafkaTracesProducer{
		producer:  producer,
		topic:     config.Topic,
		marshaler: marshaler,
		logger:    set.Logger,
	}

	if set.Logger != nil {
		set.Logger.Info("Kafka traces exporter created successfully",
			zap.Strings("brokers", config.Brokers),
			zap.String("topic", config.Topic),
			zap.String("encoding", config.Encoding))
	}

	return exp, nil
}

func newLogsExporter(config Config, set exporter.Settings, marshalers map[string]LogsMarshaler) (*kafkaLogsProducer, error) {
	marshaler := marshalers[config.Encoding]
	if marshaler == nil {
		if set.Logger != nil {
			set.Logger.Error("Unrecognized encoding for logs exporter", zap.String("encoding", config.Encoding))
		}
		return nil, errUnrecognizedEncoding
	}

	if set.Logger != nil {
		set.Logger.Info("Creating Kafka logs exporter",
			zap.Strings("brokers", config.Brokers),
			zap.String("topic", config.Topic),
			zap.String("encoding", config.Encoding))
	}

	producer, err := newSaramaProducer(config, set.Logger)
	if err != nil {
		if set.Logger != nil {
			set.Logger.Error("Failed to create Kafka logs exporter", zap.Error(err))
		}
		return nil, err
	}

	exp := &kafkaLogsProducer{
		producer:  producer,
		topic:     config.Topic,
		marshaler: marshaler,
		logger:    set.Logger,
	}

	if set.Logger != nil {
		set.Logger.Info("Kafka logs exporter created successfully",
			zap.Strings("brokers", config.Brokers),
			zap.String("topic", config.Topic),
			zap.String("encoding", config.Encoding))
	}

	return exp, nil

}
