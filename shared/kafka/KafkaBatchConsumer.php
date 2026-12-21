<?php

namespace StreamGuard\Kafka;

use Closure;
use RdKafka\Conf;
use RdKafka\KafkaConsumer;
use RdKafka\Message;
use Throwable;

final class KafkaBatchConsumer
{
    private bool $shouldStop = false;

    /**
     * Consume messages in micro-batches with manual offset commit,
     * cooperative-sticky rebalancing, DLT routing on poison pills,
     * and graceful SIGTERM/SIGINT shutdown.
     *
     * @param string[] $topics
     * @param Closure  $batchHandler fn(array<int, array{raw: Message, envelope: EventEnvelope}> $batch): void
     * @param Closure  $logger       fn(string $level, string $msg): void
     */
    public function consume(
        string $groupId,
        array $topics,
        Closure $batchHandler,
        Closure $logger,
        int $batchSize = 50,
        float $flushSeconds = 1.0,
        string $autoOffsetReset = 'earliest',
    ): void {
        if (extension_loaded('pcntl')) {
            pcntl_async_signals(true);
            pcntl_signal(SIGTERM, fn () => $this->shouldStop = true);
            pcntl_signal(SIGINT, fn () => $this->shouldStop = true);
        }

        $conf = new Conf();
        $conf->set('metadata.broker.list', KafkaConfig::brokers());
        $conf->set('group.id', $groupId);
        $conf->set('auto.offset.reset', $autoOffsetReset);
        $conf->set('enable.auto.commit', 'false');
        $conf->set('partition.assignment.strategy', 'cooperative-sticky');
        $conf->set('session.timeout.ms', '10000');

        $consumer  = new KafkaConsumer($conf);
        $dltPub    = new KafkaPublisher();
        $dltTopic  = KafkaConfig::dltTopic();

        $consumer->subscribe($topics);
        $logger('info', "[*] Kafka Batch Consumer started (group={$groupId}, topics=" . implode(',', $topics) . ", batch={$batchSize}, manual_commit=true)");

        $batch     = [];
        $lastFlush = microtime(true);

        $flush = function () use (&$batch, $batchHandler, $consumer, $dltPub, $dltTopic, $logger) {
            if (empty($batch)) {
                return;
            }

            try {
                $batchHandler($batch);
                $consumer->commit();
            } catch (Throwable $batchErr) {
                // Fallback: isolate poison messages individually so 1 bad record never blocks the whole batch/partition!
                $logger('warn', "[!] Batch failed ({$batchErr->getMessage()}); isolating messages individually...");

                foreach ($batch as $item) {
                    try {
                        $batchHandler([$item]);
                    } catch (Throwable $singleErr) {
                        $raw = $item['raw'];
                        $logger('error', "[☠] Poison message P{$raw->partition}@{$raw->offset} -> routing to [{$dltTopic}]: {$singleErr->getMessage()}");

                        $dltPub->publish(
                            $dltTopic,
                            (string) ($raw->key ?? 'unknown'),
                            $item['envelope'],
                            [
                                'x-original-topic'     => (string) $raw->topic_name,
                                'x-original-partition' => (string) $raw->partition,
                                'x-original-offset'    => (string) $raw->offset,
                                'x-error-reason'       => substr($singleErr->getMessage(), 0, 250),
                                'x-failed-at'          => gmdate('Y-m-d\TH:i:s\Z'),
                            ]
                        );
                    }
                }

                $consumer->commit();
            }

            $batch = [];
        };

        while (!$this->shouldStop) {
            $msg = $consumer->consume(500);

            if ($msg->err === RD_KAFKA_RESP_ERR_NO_ERROR) {
                try {
                    $envelope = EventEnvelope::fromJson((string) $msg->payload);
                    $batch[]  = ['raw' => $msg, 'envelope' => $envelope];
                } catch (Throwable $parseErr) {
                    $logger('error', "[☠] Unparseable JSON at P{$msg->partition}@{$msg->offset} -> DLT");
                    $fallback = EventEnvelope::create('raw.corrupted', ['raw' => (string) $msg->payload], $groupId);
                    $dltPub->publish($dltTopic, (string) ($msg->key ?? 'unknown'), $fallback, [
                        'x-original-topic'     => (string) $msg->topic_name,
                        'x-original-partition' => (string) $msg->partition,
                        'x-original-offset'    => (string) $msg->offset,
                        'x-error-reason'       => substr($parseErr->getMessage(), 0, 250),
                    ]);
                    $consumer->commit($msg);
                }
            } elseif ($msg->err !== RD_KAFKA_RESP_ERR__TIMED_OUT && $msg->err !== RD_KAFKA_RESP_ERR__PARTITION_EOF) {
                $logger('warn', "[!] Kafka consume warning: {$msg->errstr()}");
            }

            if (count($batch) >= $batchSize || (!empty($batch) && (microtime(true) - $lastFlush) >= $flushSeconds)) {
                $flush();
                $lastFlush = microtime(true);
            }
        }

        // Flush any remaining messages and explicitly leave the consumer group cleanly
        $flush();
        $consumer->unsubscribe();
        $consumer->close();
        $logger('info', "Consumer [{$groupId}] shut down gracefully.");
    }
}
