<?php

namespace App\Console\Commands;

use Illuminate\Console\Command;
use Illuminate\Support\Facades\DB;
use RuntimeException;
use StreamGuard\Kafka\KafkaBatchConsumer;
use StreamGuard\Kafka\KafkaConfig;

class ConsumeLedgerEventsCommand extends Command
{
    protected $signature = 'ledger:consume {--batch=50 : Max messages per DB transaction}';
    protected $description = 'High-throughput Batch Ledger Consumer (group=ledger-group) with bulk DB upserts & Inbox deduplication';

    public function handle(KafkaBatchConsumer $consumer): int
    {
        $batchSize = (int) $this->option('batch');

        $consumer->consume(
            groupId: 'ledger-group',
            topics: [KafkaConfig::transactionsTopic()],
            batchHandler: function (array $batch) {
                $t0 = microtime(true);

                // Validate poison pills BEFORE mutating DB so KafkaBatchConsumer isolates only the poison message to DLT!
                foreach ($batch as $item) {
                    if (($item['envelope']->payload['simulate_poison'] ?? false) === true) {
                        throw new RuntimeException("Corrupted ledger event {$item['envelope']->eventId}");
                    }
                }

                $applied    = 0;
                $duplicates = 0;

                DB::transaction(function () use ($batch, &$applied, &$duplicates) {
                    $eventIds = array_map(fn ($item) => $item['envelope']->eventId, $batch);
                    $existing = DB::table('processed_events')
                        ->whereIn('event_id', $eventIds)
                        ->pluck('event_id')
                        ->flip()
                        ->all();

                    $accountDeltas = [];
                    $inboxRows     = [];
                    $now           = now();

                    foreach ($batch as $item) {
                        $event = $item['envelope'];
                        $raw   = $item['raw'];

                        if (isset($existing[$event->eventId])) {
                            $duplicates++;
                            continue;
                        }

                        // Prevent duplicates inside the same batch as well
                        $existing[$event->eventId] = true;

                        $p      = $event->payload;
                        $acc    = (string) $p['account_id'];
                        $amount = (int) $p['amount_cents'];
                        $delta  = (($p['type'] ?? 'deposit') === 'withdraw') ? -$amount : $amount;

                        if (!isset($accountDeltas[$acc])) {
                            $accountDeltas[$acc] = ['delta' => 0, 'count' => 0, 'last_offset' => 0];
                        }
                        $accountDeltas[$acc]['delta']       += $delta;
                        $accountDeltas[$acc]['count']       += 1;
                        $accountDeltas[$acc]['last_offset']  = max($accountDeltas[$acc]['last_offset'], (int) $raw->offset);

                        $inboxRows[] = [
                            'event_id'       => $event->eventId,
                            'event_type'     => $event->eventType,
                            'correlation_id' => $event->correlationId,
                            'processed_at'   => $now,
                        ];
                        $applied++;
                    }

                    // Apply aggregated per-account balance updates in one atomic transaction
                    foreach ($accountDeltas as $accountId => $stats) {
                        DB::statement(
                            'INSERT INTO account_ledgers (account_id, balance_cents, tx_count, last_offset, created_at, updated_at)
                             VALUES (?, ?, ?, ?, ?, ?)
                             ON DUPLICATE KEY UPDATE
                               balance_cents = balance_cents + VALUES(balance_cents),
                               tx_count      = tx_count + VALUES(tx_count),
                               last_offset   = GREATEST(last_offset, VALUES(last_offset)),
                               updated_at    = VALUES(updated_at)',
                            [$accountId, $stats['delta'], $stats['count'], $stats['last_offset'], $now, $now]
                        );
                    }

                    if (!empty($inboxRows)) {
                        DB::table('processed_events')->insert($inboxRows);
                    }
                });

                $ms = round((microtime(true) - $t0) * 1000, 1);
                $this->info("[✓] Committed batch of " . count($batch) . " msg(s) in {$ms}ms (applied={$applied}, dupes={$duplicates})");
            },
            logger: fn (string $level, string $msg) => $this->{$level}($msg),
            batchSize: $batchSize,
            flushSeconds: 1.0,
        );

        return 0;
    }
}
