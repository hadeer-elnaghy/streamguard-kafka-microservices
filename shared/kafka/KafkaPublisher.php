<?php

namespace StreamGuard\Kafka;

use RdKafka\Conf;
use RdKafka\Message;
use RdKafka\Producer;
use RuntimeException;

final class KafkaPublisher
{
    private ?Producer $producer = null;
    private ?string $lastError = null;

    private function producer(): Producer
    {
        if ($this->producer !== null) {
            return $this->producer;
        }

        $conf = new Conf();
        $conf->set('metadata.broker.list', KafkaConfig::brokers());

        // Production durability + throughput settings
        $conf->set('enable.idempotence', 'true');
        $conf->set('acks', 'all');
        $conf->set('retries', '5');
        $conf->set('linger.ms', '10');
        $conf->set('batch.size', '65536');
        $conf->set('compression.type', 'lz4');

        $conf->setDrMsgCb(function (Producer $kafka, Message $message) {
            if ($message->err !== RD_KAFKA_RESP_ERR_NO_ERROR) {
                $this->lastError = $message->errstr();
            }
        });

        $this->producer = new Producer($conf);

        return $this->producer;
    }

    /**
     * Queue a keyed JSON event into librdkafka's internal batch buffer.
     * Call flush() to guarantee broker persistence (acks=all).
     */
    public function enqueue(string $topicName, string $partitionKey, EventEnvelope $envelope, array $extraHeaders = []): void
    {
        $producer = $this->producer();
        $topic    = $producer->newTopic($topicName);

        $headers = array_merge([
            'x-event-id'       => $envelope->eventId,
            'x-event-type'     => $envelope->eventType,
            'x-event-version'  => (string) $envelope->eventVersion,
            'x-correlation-id' => $envelope->correlationId,
            'x-producer'       => $envelope->producer,
        ], $extraHeaders);

        $topic->producev(
            RD_KAFKA_PARTITION_UA,
            0,
            $envelope->toJson(),
            $partitionKey,
            $headers
        );

        $producer->poll(0);
    }

    public function publish(string $topicName, string $partitionKey, EventEnvelope $envelope, array $extraHeaders = []): void
    {
        $this->lastError = null;
        $this->enqueue($topicName, $partitionKey, $envelope, $extraHeaders);
        $this->flush();
    }

    public function flush(int $timeoutMs = 10000): void
    {
        $result = $this->producer()->flush($timeoutMs);

        if ($result !== RD_KAFKA_RESP_ERR_NO_ERROR) {
            throw new RuntimeException("Kafka flush timed out (code={$result})");
        }

        if ($this->lastError !== null) {
            $err = $this->lastError;
            $this->lastError = null;
            throw new RuntimeException("Kafka delivery error: {$err}");
        }
    }
}
