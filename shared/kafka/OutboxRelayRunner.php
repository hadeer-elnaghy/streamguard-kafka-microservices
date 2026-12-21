<?php

namespace StreamGuard\Kafka;

use Closure;
use Illuminate\Support\Facades\DB;
use Throwable;

final class OutboxRelayRunner
{
    private bool $shouldStop = false;

    public function run(
        string $producerName,
        KafkaPublisher $publisher,
        Closure $logger,
        bool $once = false,
        int $pollIntervalSeconds = 1,
    ): void {
        if (extension_loaded('pcntl')) {
            pcntl_async_signals(true);
            pcntl_signal(SIGTERM, fn () => $this->shouldStop = true);
            pcntl_signal(SIGINT, fn () => $this->shouldStop = true);
        }

        $logger('info', "[*] Kafka Outbox Relay [{$producerName}] started.");

        while (!$this->shouldStop) {
            try {
                $rows = DB::table('outbox_messages')
                    ->whereNull('published_at')
                    ->orderBy('id')
                    ->limit(200)
                    ->get();

                if ($rows->isNotEmpty()) {
                    $ids = [];
                    foreach ($rows as $row) {
                        $envelope = EventEnvelope::create(
                            eventType: $row->event_type,
                            payload: json_decode($row->payload, true, 512, JSON_THROW_ON_ERROR),
                            producer: $producerName,
                            eventId: $row->event_id,
                            correlationId: $row->correlation_id,
                        );

                        $publisher->enqueue($row->topic, $row->partition_key, $envelope);
                        $ids[] = $row->id;
                    }

                    // Single flush confirms entire micro-batch with acks=all!
                    $publisher->flush(10000);

                    DB::table('outbox_messages')
                        ->whereIn('id', $ids)
                        ->update(['published_at' => now()]);

                    $logger('info', "[→] Relayed batch of " . count($ids) . " event(s) to Kafka (acks=all, LZ4)");
                }
            } catch (Throwable $e) {
                $logger('warn', "[!] Outbox relay retryable error: {$e->getMessage()}");
            }

            if ($once) {
                break;
            }

            sleep($pollIntervalSeconds);
        }

        $logger('info', "Outbox Relay [{$producerName}] shut down gracefully.");
    }
}
