<?php

namespace StreamGuard\Kafka;

use RdKafka\Conf;
use RdKafka\KafkaConsumer;

final class DltReplayer
{
    /**
     * Inspect or replay messages from transactions.dlt back into transactions.raw.
     */
    public function inspectOrReplay(bool $replay = false, int $limit = 100): array
    {
        $conf = new Conf();
        $conf->set('metadata.broker.list', KafkaConfig::brokers());
        $conf->set('group.id', $replay ? 'streamguard-dlt-replayer' : 'streamguard-dlt-inspector-' . uniqid());
        $conf->set('auto.offset.reset', 'earliest');
        $conf->set('enable.auto.commit', 'false');

        $consumer  = new KafkaConsumer($conf);
        $publisher = new KafkaPublisher();
        $consumer->subscribe([KafkaConfig::dltTopic()]);

        $items = [];

        try {
            for ($i = 0; $i < $limit; $i++) {
                $msg = $consumer->consume(2000);
                if ($msg->err === RD_KAFKA_RESP_ERR__TIMED_OUT || $msg->err === RD_KAFKA_RESP_ERR__PARTITION_EOF) {
                    break;
                }
                if ($msg->err !== RD_KAFKA_RESP_ERR_NO_ERROR) {
                    break;
                }

                $envelope = EventEnvelope::fromJson((string) $msg->payload);
                $items[]  = [
                    'offset'         => $msg->offset,
                    'key'            => $msg->key,
                    'event_id'       => $envelope->eventId,
                    'event_type'     => $envelope->eventType,
                    'correlation_id' => $envelope->correlationId,
                    'error'          => $msg->headers['x-error-reason'] ?? 'unknown',
                ];

                if ($replay) {
                    $publisher->publish(KafkaConfig::transactionsTopic(), (string) ($msg->key ?? 'unknown'), $envelope);
                    $consumer->commit($msg);
                }
            }
        } finally {
            $consumer->close();
        }

        return $items;
    }
}
