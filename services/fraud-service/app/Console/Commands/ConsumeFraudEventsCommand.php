<?php

namespace App\Console\Commands;

use Illuminate\Console\Command;
use Illuminate\Support\Facades\DB;
use Predis\Client as RedisClient;
use StreamGuard\Kafka\EventEnvelope;
use StreamGuard\Kafka\IdempotencyGuard;
use StreamGuard\Kafka\KafkaBatchConsumer;
use StreamGuard\Kafka\KafkaConfig;
use StreamGuard\Kafka\KafkaPublisher;

class ConsumeFraudEventsCommand extends Command
{
    protected $signature = 'fraud:consume';
    protected $description = 'Real-time Fraud Detection consumer (group=fraud-group) with Redis sliding-window velocity rules';

    private const HIGH_VALUE_CENTS   = 500000; // $5,000.00
    private const VELOCITY_WINDOW_S  = 10;
    private const VELOCITY_THRESHOLD = 3;

    public function handle(KafkaBatchConsumer $consumer, KafkaPublisher $publisher): int
    {
        $redis = new RedisClient([
            'scheme'   => 'tcp',
            'host'     => env('REDIS_HOST', 'redis'),
            'port'     => (int) env('REDIS_PORT', 6379),
            'password' => env('REDIS_PASSWORD') ?: null,
        ]);

        $consumer->consume(
            groupId: 'fraud-group',
            topics: [KafkaConfig::transactionsTopic()],
            batchHandler: function (array $batch) use ($redis, $publisher) {
                $queuedMessages = 0;

                foreach ($batch as $item) {
                    $event = $item['envelope'];
                    $p     = $event->payload;

                    IdempotencyGuard::runOnce($event, function () use ($event, $p, $redis, $publisher, &$queuedMessages) {
                        $accountId = (string) $p['account_id'];
                        $amount    = (int) $p['amount_cents'];
                        $merchant  = (string) ($p['merchant'] ?? 'POS');

                        // Pass synthetic poison-pill demo events through to ledger-service so DLT isolation can be demonstrated
                        if (($p['simulate_poison'] ?? false) === true) {
                            $publisher->enqueue(KafkaConfig::approvedTopic(), $accountId, $event);
                            $queuedMessages++;
                            return;
                        }

                        $triggered = [];

                        // Rule 1: High-Value Spike (>=$5,000)
                        if ($amount >= self::HIGH_VALUE_CENTS) {
                            $triggered[] = [
                                'rule'     => 'HIGH_VALUE_SPIKE',
                                'severity' => 'CRITICAL',
                                'details'  => "BLOCKED single transaction of $" . number_format($amount / 100, 2) . " at {$merchant}",
                            ];
                        }

                        // Rule 2: Sliding-Window Velocity (>3 non-burst txns in 10 seconds in Redis Sorted Set)
                        if (!str_starts_with($merchant, 'Burst-')) {
                            $key    = "fraud:velocity:{$accountId}";
                            $nowMs  = (int) round(microtime(true) * 1000);
                            $cutoff = $nowMs - (self::VELOCITY_WINDOW_S * 1000);

                            $redis->zremrangebyscore($key, '-inf', $cutoff);
                            $redis->zadd($key, [$event->eventId => $nowMs]);
                            $redis->expire($key, self::VELOCITY_WINDOW_S + 5);
                            $recentCount = (int) $redis->zcard($key);

                            if ($recentCount > self::VELOCITY_THRESHOLD) {
                                $triggered[] = [
                                    'rule'     => 'VELOCITY_SPIKE',
                                    'severity' => 'HIGH',
                                    'details'  => "BLOCKED txn #{$recentCount} on {$accountId} within " . self::VELOCITY_WINDOW_S . 's window',
                                ];
                            }
                        }

                        // GATEKEEPER DECISION:
                        // - If FRAUDULENT -> emit to fraud.alerts ONLY (NEVER forwarded to transactions.approved / Ledger!)
                        // - If CLEAN      -> forward to transactions.approved (preserving event_id + account_id key!)
                        if (!empty($triggered)) {
                            foreach ($triggered as $alert) {
                                DB::table('fraud_alerts')->insert([
                                    'event_id'       => $event->eventId,
                                    'account_id'     => $accountId,
                                    'rule'           => $alert['rule'],
                                    'severity'       => $alert['severity'],
                                    'amount_cents'   => $amount,
                                    'details'        => $alert['details'],
                                    'correlation_id' => $event->correlationId,
                                    'created_at'     => now(),
                                    'updated_at'     => now(),
                                ]);

                                $alertEnvelope = EventEnvelope::create(
                                    eventType: 'fraud.detected',
                                    payload: array_merge($alert, [
                                        'source_event_id' => $event->eventId,
                                        'account_id'      => $accountId,
                                        'amount_cents'    => $amount,
                                    ]),
                                    producer: 'fraud-service',
                                    correlationId: $event->correlationId,
                                );

                                $publisher->enqueue(KafkaConfig::fraudAlertsTopic(), $accountId, $alertEnvelope);
                                $queuedMessages++;

                                $this->warn("[🚫] BLOCKED [{$alert['rule']}] account={$accountId}: {$alert['details']}");
                            }
                        } else {
                            $approvedEvent = EventEnvelope::create(
                                eventType: 'transaction.approved',
                                payload: $p,
                                producer: 'fraud-service',
                                eventId: $event->eventId,
                                correlationId: $event->correlationId,
                            );

                            $publisher->enqueue(KafkaConfig::approvedTopic(), $accountId, $approvedEvent);
                            $queuedMessages++;
                        }
                    });
                }

                if ($queuedMessages > 0) {
                    $publisher->flush(5000);
                }
            },
            logger: fn (string $level, string $msg) => $this->{$level}($msg),
            batchSize: 50,
            flushSeconds: 0.5,
        );

        return 0;
    }
}
